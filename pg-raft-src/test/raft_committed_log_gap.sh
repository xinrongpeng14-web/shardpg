#!/usr/bin/env bash
# Real SQL-log gap recovery tests against fault_cluster.sh's disposable nodes.
# The script intentionally removes committed SQL log rows from stopped fixture
# nodes using standalone PostgreSQL. Never run against an existing cluster.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || {
    echo 'Refusing: dedicated test container and matching hostname required.' >&2; exit 2;
}
root=/work/fault-test
bin=/work/pg-install/bin
cluster=/source/pg-raft-src/test/fault_cluster.sh
smoke=/source/pg-raft-src/test/control_quorum_smoke.sh
[[ -f $root/DISPOSABLE-RAFT-FIXTURE && ! -L $root/DISPOSABLE-RAFT-FIXTURE &&
   $(cat "$root/DISPOSABLE-RAFT-FIXTURE") == 'SHARDPG DISPOSABLE FAULT TEST ONLY' && ! -e $root/active ]] || {
    echo 'Refusing: missing fixture marker or active fault trigger.' >&2; exit 2;
}
evidence=$root/committed-log-gap
[[ ! -e $evidence ]] || { echo 'Refusing to overwrite existing evidence.' >&2; exit 2; }
for node in 1 2 3; do
    if "$bin/pg_ctl" -D "$root/node$node" status >/dev/null 2>&1; then
        echo 'Refusing: all dedicated test nodes must initially be stopped.' >&2; exit 2
    fi
done
mkdir -m 700 "$evidence"
q() {
    local port=$1 sql=$2
    timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p "$port" -U postgres -d postgres \
        -v ON_ERROR_STOP=1 -qAt -c "$sql"
}
for node in 1 2 3; do
    wc -c < "$root/node$node/server.log" > "$evidence/node$node.log-offset"
done
bash "$cluster" start > "$evidence/start.log" 2>&1
# Do not issue any SQL during this interval: status queries can themselves
# initiate restoration and would mask a startup recovery deadlock.
sleep 18
autonomous_ok=0
for node in 1 2 3; do
    offset=$(cat "$evidence/node$node.log-offset")
    tail -c "+$((offset+1))" "$root/node$node/server.log" > "$evidence/node$node-autonomous.log"
    if grep -E 'group 0 node .*当选 LEADER' "$evidence/node$node-autonomous.log"; then
        autonomous_ok=1
    fi
done
if [[ $autonomous_ok == 1 ]]; then
    echo 'PASS: full cluster restart elected a group 0 leader without a test SQL query.'
else
    echo 'FAIL: no autonomous group 0 election observed within 18 seconds; subsequent SQL may trigger recovery.' >&2
fi
for n in 1 2 3; do
    bash "$smoke" > "$evidence/smoke-$n.log" 2>&1
done
for port in 18532 18533 18534; do
    status=$(q "$port" "SELECT state||':'||commit_index||':'||last_applied||':'||base_index FROM partdist.pg_raft_group_status() WHERE group_id=0")
    [[ $status != hardstate_error:* && $status != log_unavailable:* ]] || {
        echo "FAIL: no-gap node $port fenced: $status" >&2; exit 1;
    }
    echo "no_gap_node=$port status=$status"
done
echo 'PASS: three normal committed proposals recovered and applied without a gap.'

# Use the real compaction path, not fabricated snapshot metadata. If the
# snapshot cannot be created and verified, the scenario is explicitly marked
# unavailable instead of being reported as a pass.
snapshot_ok=0
base_before=$(q 18534 'SELECT base_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
[[ $base_before =~ ^[0-9]+$ ]] || { echo 'FAIL: invalid pre-compaction base' >&2; exit 1; }
echo "snapshot_pre_compaction_base=$base_before"
q 18534 "ALTER SYSTEM SET pg_raft.compact_threshold = '1'" > "$evidence/snapshot-alter.log" 2>&1
q 18534 'SELECT pg_reload_conf()' >> "$evidence/snapshot-alter.log" 2>&1
for _ in {1..20}; do
    [[ $(q 18534 'SHOW pg_raft.compact_threshold') == 1 ]] && break
    sleep 0.2
done
if [[ $(q 18534 'SHOW pg_raft.compact_threshold') == 1 ]]; then
    q 18534 'SELECT partdist.pg_raft_apply_committed()' > "$evidence/snapshot-apply.log" 2>&1 || true
    for _ in {1..20}; do
        base=$(q 18534 'SELECT base_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
        [[ $base =~ ^[0-9]+$ && $base -gt $base_before ]] && break
        sleep 0.2
    done
    if [[ ${base:-0} =~ ^[0-9]+$ && $base -gt $base_before ]]; then
        snap=$(q 18534 "SELECT count(*) FROM partdist.raft_snapshot WHERE singleton=1 AND last_included_index=$base AND last_included_term>0")
        if [[ $snap == 1 ]]; then
            bash "$cluster" stop-node 3 > "$evidence/snapshot-stop.log" 2>&1
            bash "$cluster" start-node 3 > "$evidence/snapshot-start.log" 2>&1
            state=$(q 18534 'SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=0')
            restored=$(q 18534 'SELECT base_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
            if [[ $state != hardstate_error && $state != log_unavailable &&
                  $restored =~ ^[1-9][0-9]*$ && $restored -ge $base ]]; then
                snapshot_ok=1
                echo "PASS: real compacted snapshot base=$base restored as $restored with state=$state."
            fi
        fi
    fi
fi
if [[ $snapshot_ok == 0 ]]; then
    echo 'NOT COVERED: a valid real snapshot/restore could not be established.'
fi

# Record exact committed indices while all fixture nodes are live. Nodes 1/2
# use the default no-compaction threshold, so base 0 is required.
for node in 1 2; do
    port=$((18531+node))
    status=$(q "$port" 'SELECT commit_index||chr(124)||base_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
    IFS='|' read -r committed base <<< "$status"
    [[ $committed =~ ^[0-9]+$ && $committed -ge 3 && $base == 0 ]] || {
        echo "FAIL: node $node lacks suitable real committed history: $status" >&2; exit 1;
    }
    # node1 loses the tail; node2 loses an interior entry but keeps the tail.
    if [[ $node == 1 ]]; then missing=$committed; else missing=$((committed-1)); fi
    # Shared commit can be observed before the RPC's SQL marking transaction
    # ends. Wait for the exact fixture rows instead of assuming that visibility
    # is simultaneous. The following assertions still require committed rows.
    for _ in {1..50}; do
        ready=$(q "$port" "SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index IN ($missing,$committed) AND committed")
        if [[ $node == 1 && $ready == 1 || $node == 2 && $ready == 2 ]]; then break; fi
        sleep 0.1
    done
    found=$(q "$port" "SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=$missing AND committed")
    [[ $found == 1 ]] || { echo "FAIL: node $node index $missing is not a committed SQL row" >&2; exit 1; }
    if [[ $node == 2 ]]; then
        [[ $(q "$port" "SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=$committed AND committed") == 1 ]] || {
            echo 'FAIL: interior-gap fixture has no higher committed row.' >&2; exit 1;
        }
    fi
    # Keep an exact committed row as test evidence and for the later retry.
    q "$port" "COPY (SELECT group_id,log_index,term,op_type,payload,committed FROM partdist.raft_log WHERE group_id=0 AND log_index=$missing) TO STDOUT WITH CSV" > "$evidence/node$node-original.csv"
    [[ -s $evidence/node$node-original.csv ]] || { echo 'FAIL: could not preserve committed row.' >&2; exit 1; }
    printf '%s %s %s\n' "$node" "$committed" "$missing" >> "$evidence/targets.txt"
done
bash "$cluster" stop > "$evidence/stop-all.log" 2>&1

while read -r node committed missing; do
    pgdata=$root/node$node
    hs=$pgdata/pg_raft_hardstate
    cp -p "$hs" "$evidence/node$node.hardstate-before"
    sha256sum "$hs" > "$evidence/node$node.hardstate-before.sha256"
    python3 - "$hs" "$committed" <<'PY'
import pathlib, struct, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
if len(raw) != 56:
    raise SystemExit('FAIL: unexpected hardstate size')
commit = struct.unpack_from('=q', raw, 24)[0]
if commit != int(sys.argv[2]):
    raise SystemExit(f'FAIL: disk commit {commit} does not match SQL-observed {sys.argv[2]}')
PY
    # A standalone backend has no pg_raft workers. Disable extension preloads
    # to ensure the only intended mutation is this one fixture-table DELETE.
    printf 'DELETE FROM partdist.raft_log WHERE group_id=0 AND log_index=%s;\n' "$missing" > "$evidence/node$node-delete.sql"
    "$bin/postgres" --single -D "$pgdata" -c shared_preload_libraries='' postgres \
        < "$evidence/node$node-delete.sql" > "$evidence/node$node-single-user.log" 2>&1
    bash "$cluster" start-node "$node" > "$evidence/node$node-start.log" 2>&1
    port=$((18531+node))
    present=$(q "$port" "SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=$missing")
    [[ $present == 0 ]] || { echo "FAIL: committed row $missing was not removed on node $node" >&2; exit 1; }
    status=$(q "$port" 'SELECT state||chr(124)||current_term||chr(124)||commit_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
    IFS='|' read -r state term reported_commit <<< "$status"
    [[ $state == log_unavailable && $reported_commit == "$committed" ]] || {
        echo "FAIL: node $node gap was not fenced or commit changed: $status" >&2; exit 1;
    }
    response=$(q "$port" "SELECT partdist.pg_raft_rpc('RV $((term+100)) 3 9223372036854775807 9223372036854775807 0')")
    [[ $response =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: node $node granted a vote after gap: $response" >&2; exit 1; }
    prevote=$(q "$port" "SELECT partdist.pg_raft_rpc('PV $((term+100)) 3 9223372036854775807 9223372036854775807 0')")
    [[ $prevote =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: node $node granted a prevote after gap: $prevote" >&2; exit 1; }
    append=$(q "$port" "SELECT partdist.pg_raft_append_entries($((term+100)),3,0,0,0,NULL,NULL,NULL,NULL,0,NULL)")
    [[ $append =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: node $node acknowledged AppendEntries after gap: $append" >&2; exit 1; }
    proposal=$(q "$port" "SELECT partdist.pg_raft_group_propose(0,'OP_NODE_STATUS','{\"node_id\":3,\"status\":\"active\"}')")
    [[ $proposal == 0 ]] || { echo "FAIL: node $node accepted a proposal after gap: $proposal" >&2; exit 1; }
    cmp "$hs" "$evidence/node$node.hardstate-before" || {
        echo "FAIL: node $node hardstate changed after detecting the gap" >&2; exit 1;
    }
    echo "PASS: node=$node missing=$missing committed=$committed state=$state vote=$response prevote=$prevote append=$append proposal=$proposal; hardstate unchanged."
    # Restore only the exact original SQL record; a subsequent observation
    # must be able to retry restoration without resetting shared memory.
    "$bin/psql" -X -w -h 127.0.0.1 -p "$port" -U postgres -d postgres \
        -v ON_ERROR_STOP=1 -qAt -c "\\copy partdist.raft_log(group_id,log_index,term,op_type,payload,committed) FROM '$evidence/node$node-original.csv' WITH CSV" \
        > "$evidence/node$node-repair.log" 2>&1
    recovered=$(q "$port" 'SELECT state||chr(124)||commit_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
    IFS='|' read -r recovered_state recovered_commit <<< "$recovered"
    [[ $recovered_state != log_unavailable && $recovered_state != hardstate_error && $recovered_commit == "$committed" ]] || {
        echo "FAIL: node $node did not retry after restoring the original row: $recovered" >&2; exit 1;
    }
    echo "PASS: node=$node retried recovery after the exact committed row was restored."
    bash "$cluster" stop-node "$node" > "$evidence/node$node-stop.log" 2>&1
done < "$evidence/targets.txt"
[[ $snapshot_ok == 1 && $autonomous_ok == 1 ]] || exit 2
echo 'PASS: genuine committed tail/interior gaps fenced; intact and real snapshot cases recovered.'
