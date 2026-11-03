#!/usr/bin/env bash
# Disposable three-node raw Raft fixture for hardstate fault injection.
# Run ONLY as postgres in the dedicated no-network test container. This script
# creates no container, never uses existing PGDATA, and never removes data.
#
#   export SHARDPG_TEST_ISOLATED=1 SHARDPG_TEST_CONTAINER_HOSTNAME="$(hostname)"
#   bash /source/pg-raft-src/test/fault_cluster.sh create
#   bash /source/pg-raft-src/test/fault_cluster.sh status
#   bash /source/pg-raft-src/test/fault_cluster.sh stop
#   FAULT_NODE=2 FAULT_MODE=write FAULT_GROUP=123 bash .../fault_cluster.sh start-node 2
#
# Optional injection at startup: FAULT_NODE=2 FAULT_MODE=write FAULT_GROUP=0.
# FAULT_KIND=seen targets the independent pg_raft_seen marker; default is
# hardstate. For either, the group suffix is selected by FAULT_GROUP.
# Set up the trigger only after the nodes are running:
#   touch /work/fault-test/active
# Remove the trigger before stopping/restarting. The injection mode and target
# are process environment variables and can only be changed by restarting that
# node. Check /work/fault-test/hit to prove the target fault fired.
#
# This fixture provisions only raw Raft / partdist metadata, not Citus worker
# registration, data shards or application transactions. It must not be used
# as evidence that any of those flows work.
# Fresh PGDATA uses the installed history initializer. Legacy artificial
# hardstate preseeding is incompatible with trusted history and is refused.
set -euo pipefail
umask 077

[[ ${SHARDPG_TEST_PRESEED_NEW_GROUP:-0} != 1 ]] || {
  echo 'Refusing legacy empty-hardstate preseeding; use the real history initializer.' >&2; exit 2;
}

[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv ]] || {
  echo 'Refusing: dedicated Docker environment and SHARDPG_TEST_ISOLATED=1 are required.' >&2
  exit 2
}
[[ -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || {
  echo 'Refusing: SHARDPG_TEST_CONTAINER_HOSTNAME must identify this disposable container.' >&2
  exit 2
}
[[ $(id -u) != 0 ]] || { echo 'Refusing to run PostgreSQL as root.' >&2; exit 2; }

root=/work/fault-test
bin=/work/pg-install/bin
src=/source/pg-raft-src/test
marker=$root/DISPOSABLE-RAFT-FIXTURE
expected_marker='SHARDPG DISPOSABLE FAULT TEST ONLY'
socket_dir=$root/socket
peers='1@127.0.0.1:18532,2@127.0.0.1:18533,3@127.0.0.1:18534'
action=${1:-}

[[ -d /work && ! -L /work ]] || { echo 'Unexpected /work location.' >&2; exit 2; }
[[ ! -L "$root" ]] || { echo 'Refusing symlinked fixture directory.' >&2; exit 2; }
for program in initdb pg_ctl psql pg_isready; do
  [[ -x $bin/$program ]] || { echo "Missing $bin/$program" >&2; exit 2; }
done

verify_marker() {
  [[ -d $root && -f $marker && ! -L $marker && $(cat "$marker") == "$expected_marker" ]] || {
    echo 'Refusing to access an unmarked test fixture.' >&2
    exit 2
  }
}

q() {
  local port=$1 sql=$2
  "$bin/psql" -X -w -h 127.0.0.1 -p "$port" -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -qAt -c "$sql"
}

start_node() {
  local node=$1 target mode group kind
  if [[ ${FAULT_NODE:-} == "$node" ]]; then
    mode=${FAULT_MODE:?FAULT_MODE is required when FAULT_NODE is set}
    group=${FAULT_GROUP:-0}
    kind=${FAULT_KIND:-hardstate}
    [[ $group =~ ^[0-9]+$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
    case $mode in open_write|open_read|write|short_write|fsync|dir_fsync|dir_fsync_existing|rename|close|read|hold_rename) ;;
      *) echo 'Invalid FAULT_MODE.' >&2; exit 2 ;;
    esac
    case $kind in
      hardstate) target="$root/node$node/pg_raft_hardstate" ;;
      seen) target="$root/node$node/pg_raft_seen" ;;
      *) echo 'Invalid FAULT_KIND.' >&2; exit 2 ;;
    esac
    [[ $group == 0 ]] || target="$target.$group"
    env LD_PRELOAD="$root/hardstate_fault.so" SHARDPG_TEST_ISOLATED=1 \
      SHARDPG_FAULT_TARGET="$target" SHARDPG_FAULT_MODE="$mode" \
      SHARDPG_FAULT_TRIGGER="$root/active" SHARDPG_FAULT_HIT="$root/hit" SHARDPG_FAULT_RELEASE="$root/release" \
      "$bin/pg_ctl" -D "$root/node$node" -l "$root/node$node/server.log" -w -t 90 start
  else
    "$bin/pg_ctl" -D "$root/node$node" -l "$root/node$node/server.log" -w -t 90 start
  fi
}

case $action in
  create)
    [[ ! -e $root ]] || { echo "Refusing existing path $root; inspect manually." >&2; exit 2; }
    for port in 18532 18533 18534; do
      if (exec 9<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
        echo "Refusing occupied port $port." >&2
        exit 2
      fi
    done
    mkdir -m 700 "$root" "$socket_dir"
    printf '%s\n' "$expected_marker" > "$marker"
    cc -std=c11 -Wall -Wextra -Werror -shared -fPIC \
      "$src/hardstate_fault_inject.c" -ldl -o "$root/hardstate_fault.so"
    for node in 1 2 3; do
      port=$((18531 + node))
      "$bin/pg_raft_initdb" --pg-bin "$bin" --node-id "$node" -D "$root/node$node" -- -U postgres --no-locale --encoding=UTF8 \
        --auth=trust > "$root/init$node.log" 2>&1
      if [[ $node == 1 ]]; then tso_master=on; else tso_master=off; fi
      # Keep test node 2 from starting its own data-group election during the
      # controlled RPC window; nodes 1 and 3 can still elect a control leader.
      if [[ $node == 2 ]]; then election_timeout=60000; else election_timeout=3000; fi
      cat >> "$root/node$node/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $port
unix_socket_directories = '$socket_dir'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '32MB'
max_connections = 30
max_worker_processes = 24
max_prepared_transactions = 30
fsync = on
full_page_writes = on
pg_raft.node_id = $node
pg_raft.raft_enabled = on
pg_raft.peers = '$peers'
pg_raft.coordinator_node_id = 1
pg_raft.max_groups = 64
pg_raft.election_timeout_ms = $election_timeout
pg_partdist.tso_master = $tso_master
pg_partdist.tso_conninfo = 'host=127.0.0.1 port=18532 dbname=postgres user=postgres'
citus.recover_2pc_interval = -1
EOF
      cat > "$root/node$node/pg_hba.conf" <<'EOF'
local all all trust
host all all 127.0.0.1/32 trust
EOF
    done
    for node in 1 2 3; do start_node "$node"; done
    for port in 18532 18533 18534; do
      q "$port" 'CREATE EXTENSION citus'
      q "$port" 'SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_partdist'
      q "$port" 'SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_raft'
      q "$port" "INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat) VALUES
        (1,'127.0.0.1',18532,'active',now()),
        (2,'127.0.0.1',18533,'active',now()),
        (3,'127.0.0.1',18534,'active',now())"
    done
    echo 'Fixture initialized; run status and verify a unique leader before testing.'
    ;;
  start)
    verify_marker
    for node in 1 2 3; do start_node "$node"; done
    ;;
  start-node)
    verify_marker
    node=${2:-}
    [[ $node =~ ^[123]$ ]] || { echo 'Specify fixture node 1, 2 or 3.' >&2; exit 2; }
    if "$bin/pg_ctl" -D "$root/node$node" status >/dev/null 2>&1; then
      echo "Fixture node $node is already running." >&2
      exit 2
    fi
    if [[ -n ${FAULT_NODE:-} && $FAULT_NODE != "$node" ]]; then
      echo 'FAULT_NODE must match the node being started.' >&2
      exit 2
    fi
    start_node "$node"
    ;;
  stop-node)
    verify_marker
    node=${2:-}
    [[ $node =~ ^[123]$ ]] || { echo 'Specify fixture node 1, 2 or 3.' >&2; exit 2; }
    [[ ! -e $root/active ]] || { echo 'Remove the test trigger before stopping.' >&2; exit 2; }
    if "$bin/pg_ctl" -D "$root/node$node" status >/dev/null 2>&1; then
      "$bin/pg_ctl" -D "$root/node$node" -m fast -w -t 90 stop
    else
      echo "Fixture node $node is already stopped." >&2
    fi
    ;;
  stop)
    verify_marker
    [[ ! -e $root/active ]] || { echo 'Remove the test trigger before stopping.' >&2; exit 2; }
    for node in 3 2 1; do
      if "$bin/pg_ctl" -D "$root/node$node" status >/dev/null 2>&1; then
        "$bin/pg_ctl" -D "$root/node$node" -m fast -w -t 90 stop
      fi
    done
    ;;
  status)
    verify_marker
    for port in 18532 18533 18534; do
      printf 'port=%s ' "$port"
      q "$port" "SELECT current_setting('pg_raft.node_id')||':'||state||':'||leader_node_id||':'||current_term||':'||commit_index||':'||last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0"
    done
    ;;
  *) echo 'Usage: fault_cluster.sh {create|start|stop|status|start-node N|stop-node N}' >&2; exit 2 ;;
esac
