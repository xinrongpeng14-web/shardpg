#!/usr/bin/env bash
# Owns only a marked v7 or v8 PGDATA in the disposable, network-isolated container.
# It never starts the PostgreSQL installations baked into the image.
set -euo pipefail
umask 077

[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} &&
   $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" && $(id -un) == postgres ]] || {
  echo 'Refusing: run as postgres in the dedicated disposable container.' >&2
  exit 2
}

fixture=${SHARDPG_TEST_FIXTURE:-v7}
[[ $fixture == v7 || $fixture == v8 ]] || {
  echo 'Refusing fixture other than v7/v8.' >&2; exit 2;
}
root=/work/scale-e2e-$fixture
marker=$root/DISPOSABLE-SCALE-FIXTURE
bin=/work/pg-install/bin
if [[ $fixture == v8 ]]; then
  port_base=18731
  cluster_uuid='1dd4d518-2667-43e5-848c-a9fed74262ae'
else
  port_base=18631
  cluster_uuid='51f02f06-5dad-4aa5-91ec-280ff6499f33'
fi
peers="1@127.0.0.1:$((port_base+1)),2@127.0.0.1:$((port_base+2)),3@127.0.0.1:$((port_base+3))"
action=${1:-}

guard() {
  [[ -d $root && ! -L $root && -f $marker && ! -L $marker &&
     $(cat "$marker") == 'SHARDPG DISPOSABLE SCALE TEST ONLY' ]] || {
    echo 'Refusing: unmarked scale fixture.' >&2
    exit 2
  }
}

q() {
  local node=$1 sql=$2
  timeout 45 "$bin/psql" -X -w -h "$root/socket" -p "$((port_base+node))" \
    -U postgres -d postgres -v ON_ERROR_STOP=1 -qAt -c "$sql"
}

case "$action" in
  create)
    [[ ! -e $root && ! -L $root ]] || {
      echo "Refusing existing scale fixture path $root" >&2; exit 2;
    }
    for port in $((port_base+1)) $((port_base+2)) $((port_base+3)) $((port_base+47)); do
      if (exec 9<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
        echo "Refusing occupied scale fixture port $port" >&2; exit 2;
      fi
    done
    mkdir -m 0700 "$root" "$root/socket"
    printf '%s\n' 'SHARDPG DISPOSABLE SCALE TEST ONLY' > "$marker"
    printf '%s\n' '127.0.0.1:*:postgres:postgres:disposable-scale-fixture-only' > "$root/pgpass"
    chmod 0600 "$root/pgpass"
    export PGPASSFILE="$root/pgpass"
    for node in 1 2 3; do
      port=$((port_base+node))
      "$bin/pg_raft_initdb" --pg-bin "$bin" --node-id "$node" \
        --cluster-uuid "$cluster_uuid" \
        --bootstrap-voters '1,2,3' \
        -D "$root/node$node" -- -U postgres --no-locale --encoding=UTF8 \
        --auth=trust > "$root/init$node.log" 2>&1
      if [[ $node == 1 ]]; then tso_master=on; else tso_master=off; fi
      cat >> "$root/node$node/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $port
unix_socket_directories = '$root/socket'
shared_preload_libraries = 'citus,pg_partdist,pg_raft'
shared_buffers = '64MB'
max_connections = 60
max_worker_processes = 32
max_prepared_transactions = 100
fsync = on
full_page_writes = on
password_encryption = 'scram-sha-256'
pg_raft.node_id = $node
pg_raft.raft_enabled = on
pg_raft.peers = '$peers'
pg_raft.coordinator_node_id = 1
pg_raft.max_groups = 256
pg_raft.election_timeout_ms = 3000
pg_partdist.tso_master = $tso_master
pg_partdist.tso_conninfo = 'host=127.0.0.1 port=$((port_base+1)) dbname=postgres user=postgres'
shardpg.first_shard_coordinator = on
citus.recover_2pc_interval = -1
EOF
      cat > "$root/node$node/pg_hba.conf" <<'EOF'
local all all trust
host all all 127.0.0.1/32 trust
EOF
    done
    for node in 1 2 3; do
      "$bin/pg_ctl" -D "$root/node$node" -l "$root/node$node/server.log" -w -t 90 start
    done
    for node in 1 2 3; do
      q "$node" 'CREATE EXTENSION citus'
      q "$node" 'SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_partdist'
      q "$node" 'SET citus.enable_ddl_propagation=off; CREATE EXTENSION pg_raft'
      q "$node" "INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat) VALUES
        (1,'127.0.0.1',$((port_base+1)),'active',now()),
        (2,'127.0.0.1',$((port_base+2)),'active',now()),
        (3,'127.0.0.1',$((port_base+3)),'active',now())"
    done
    q 1 "ALTER ROLE postgres PASSWORD 'disposable-scale-fixture-only'"
    # Fixed initial Citus registration is a pure metadata setup step. Only
    # this dedicated management connection uses Citus native commit; later
    # business DML keeps the VACU first-shard protocol enabled.
    for node in 2 3; do
      "$bin/psql" -X -v ON_ERROR_STOP=1 -h "$root/socket" \
        -p "$((port_base+1))" -U postgres -d postgres \
        -c 'SET shardpg.first_shard_coordinator=off' \
        -c "SELECT citus_add_node('127.0.0.1', $((port_base+node)))" \
        > "$root/citus-add$node.log" 2>&1
    done
    printf '%s\n' 'disposable-scale-fixture-only' > "$root/new-node-password"
    chmod 0600 "$root/new-node-password"
    echo 'Fresh three-node scale fixture initialized; no member change performed.'
    ;;
  status)
    guard
    for node in 1 2 3; do
      "$bin/pg_ctl" -D "$root/node$node" status || true
    done
    if [[ -d $root/node47 ]]; then "$bin/pg_ctl" -D "$root/node47" status || true; fi
    ;;
  stop)
    guard
    for node in 1 2 3 47; do
      [[ -d $root/node$node ]] || continue
      if "$bin/pg_ctl" -D "$root/node$node" status >/dev/null 2>&1; then
        "$bin/pg_ctl" -D "$root/node$node" -m fast -w -t 60 stop
      fi
    done
    ;;
  *) echo 'Expected create, status, or stop.' >&2; exit 2 ;;
esac
