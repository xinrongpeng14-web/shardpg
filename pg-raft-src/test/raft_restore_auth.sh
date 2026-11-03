#!/usr/bin/env bash
# Isolated fixture only: reject loopback recovery login, then restore it.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || exit 2
root=/work/fault-test
bin=/work/pg-install/bin
cluster=/source/pg-raft-src/test/fault_cluster.sh
[[ -f $root/DISPOSABLE-RAFT-FIXTURE && ! -L $root/DISPOSABLE-RAFT-FIXTURE &&
   $(cat "$root/DISPOSABLE-RAFT-FIXTURE") == 'SHARDPG DISPOSABLE FAULT TEST ONLY' && ! -e $root/active ]] || exit 2
evidence=$root/restore-auth
[[ ! -e $evidence ]] || exit 2
for node in 1 2 3; do
    "$bin/pg_ctl" -D "$root/node$node" status >/dev/null 2>&1 && exit 2
done
mkdir -m 700 "$evidence"
hba=$root/node1/pg_hba.conf
cp -p "$hba" "$evidence/pg_hba.original"
cp -p "$root/node1/pg_raft_hardstate" "$evidence/hardstate.original"
cleanup() {
    cp -p "$evidence/pg_hba.original" "$hba"
    if "$bin/pg_ctl" -D "$root/node1" status >/dev/null 2>&1; then
        "$bin/pg_ctl" -D "$root/node1" reload >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT
printf 'host all all 127.0.0.1/32 reject\n' > "$hba"
cat "$evidence/pg_hba.original" >> "$hba"
offset=$(wc -c < "$root/node1/server.log")
bash "$cluster" start-node 1 > "$evidence/start-rejected.log" 2>&1
sleep 14
tail -c "+$((offset+1))" "$root/node1/server.log" > "$evidence/rejected.log"
grep -Eq 'local log recovery connection failed|日志恢复专用连接 .*失败' "$evidence/rejected.log" || { echo 'FAIL: no recovery connection failure recorded' >&2; exit 1; }
grep -Eqi 'pg_hba.conf rejects connection|no pg_hba.conf entry|authentication failed' "$evidence/rejected.log" || { echo 'FAIL: no authentication reason recorded' >&2; exit 1; }
if grep -E 'group 0 node .*发起选举|group 0 node .*当选 LEADER' "$evidence/rejected.log"; then
    echo 'FAIL: node campaigned while local recovery authentication was rejected' >&2; exit 1
fi
cmp "$root/node1/pg_raft_hardstate" "$evidence/hardstate.original"
echo 'PASS: local recovery authentication failure logged, no campaign, hardstate unchanged.'
cp -p "$evidence/pg_hba.original" "$hba"
for node in 1 2 3; do wc -c < "$root/node$node/server.log" > "$evidence/node$node.offset"; done
"$bin/pg_ctl" -D "$root/node1" reload > "$evidence/reload.log" 2>&1
bash "$cluster" start-node 2 > "$evidence/start2.log" 2>&1
bash "$cluster" start-node 3 > "$evidence/start3.log" 2>&1
sleep 18
elected=0
for node in 1 2 3; do
    offset=$(cat "$evidence/node$node.offset")
    tail -c "+$((offset+1))" "$root/node$node/server.log" > "$evidence/node$node-recovered.log"
    if grep -E 'group 0 node .*当选 LEADER' "$evidence/node$node-recovered.log"; then elected=1; fi
done
[[ $elected == 1 ]] || { echo 'FAIL: no autonomous election after authentication repair' >&2; exit 1; }
echo 'PASS: after restoring authentication, cluster elected a leader without test SQL.'
