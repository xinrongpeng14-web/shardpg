#!/usr/bin/env bash
# Self-test of the test-only injector. It starts no databases and touches only
# a fresh private temporary directory; actual Raft fault tests are separate.
set -euo pipefail

src_dir=$(cd -- "$(dirname -- "$0")" && pwd -P)
test_dir=$(mktemp -d "${TMPDIR:-/tmp}/shardpg-hardstate-inject.XXXXXXXX")
holder=
trap 'if [[ -n ${holder:-} ]]; then kill "$holder" 2>/dev/null || true; wait "$holder" 2>/dev/null || true; fi; rm -rf -- "$test_dir"' EXIT
chmod 700 "$test_dir"

cc=${CC:-cc}
"$cc" -std=c11 -Wall -Wextra -Werror -fPIC -shared \
  "$src_dir/hardstate_fault_inject.c" -ldl -o "$test_dir/inject.so"
"$cc" -std=c11 -Wall -Wextra -Werror \
  "$src_dir/hardstate_fault_probe.c" -o "$test_dir/probe"

target="$test_dir/pg_raft_hardstate.123"
other="$test_dir/pg_raft_hardstate.123-other"
trigger="$test_dir/active"
hit="$test_dir/hit"
printf 'data' > "$target"

run_probe() {
  env LD_PRELOAD="$test_dir/inject.so" \
    SHARDPG_TEST_ISOLATED="${ISOLATED:-1}" \
    SHARDPG_FAULT_TARGET="$target" SHARDPG_FAULT_TRIGGER="$trigger" \
    SHARDPG_FAULT_HIT="$hit" SHARDPG_FAULT_MODE="$1" \
    "$test_dir/probe" "$1" "$2"
}

# Neither a missing trigger nor an omitted isolation flag may inject a fault.
run_probe write "$target"
[[ ! -e "$hit" ]] || { echo 'FAIL: unexpected hit without trigger' >&2; exit 1; }
touch "$trigger"
ISOLATED=0 run_probe write "$target"
[[ ! -e "$hit" ]] || { echo 'FAIL: unexpected hit without isolation' >&2; exit 1; }

# A neighbouring path that merely starts with TARGET is not the target.
run_probe write "$other"
[[ ! -e "$hit" ]] || { echo 'FAIL: injected unrelated file' >&2; exit 1; }

for mode in open_write open_read write short_write fsync dir_fsync rename close read; do
  rm -f -- "$hit"
  if run_probe "$mode" "$target"; then
    echo "FAIL: $mode did not fail the targeted operation" >&2
    exit 1
  fi
  [[ -f "$hit" ]] || { echo "FAIL: $mode reported failure without an injector hit" >&2; exit 1; }
  grep -Fqx "$mode pid=$(sed -n 's/.* pid=//p' "$hit" | head -n1)" "$hit" || {
    echo "FAIL: $mode produced an invalid hit record" >&2
    exit 1
  }
  printf 'PASS %s\n' "$mode"
done

rm -f -- "$hit"
direct_target="$test_dir/pg_raft_seen.123"
if env LD_PRELOAD="$test_dir/inject.so" SHARDPG_TEST_ISOLATED=1 \
  SHARDPG_FAULT_TARGET="$direct_target" SHARDPG_FAULT_TRIGGER="$trigger" \
  SHARDPG_FAULT_HIT="$hit" SHARDPG_FAULT_MODE=dir_fsync \
  "$test_dir/probe" direct_dir_fsync "$direct_target"; then
  echo 'FAIL: direct marker creation did not inject parent fsync failure' >&2
  exit 1
fi
[[ -f "$hit" ]] && grep -q '^dir_fsync pid=' "$hit" || { echo 'FAIL: direct marker directory fault did not hit' >&2; exit 1; }
echo 'PASS dir_fsync after exclusive direct creation'

rm -f -- "$hit"
printf 'marker' > "$direct_target"
if env LD_PRELOAD="$test_dir/inject.so" SHARDPG_TEST_ISOLATED=1 \
  SHARDPG_FAULT_TARGET="$direct_target" SHARDPG_FAULT_TRIGGER="$trigger" \
  SHARDPG_FAULT_HIT="$hit" SHARDPG_FAULT_MODE=dir_fsync_existing \
  "$test_dir/probe" existing_dir_fsync "$direct_target"; then
  echo 'FAIL: existing marker did not inject parent fsync failure' >&2
  exit 1
fi
[[ -f "$hit" ]] && grep -q '^dir_fsync_existing pid=' "$hit" || { echo 'FAIL: existing marker directory fault did not hit' >&2; exit 1; }
echo 'PASS dir_fsync after reading an existing file'

# Validate the barrier independently of Raft: the second test process should
# cross the first blocked process, and its early passage must be recorded.
# A Raft serialization test must assert the opposite for actual Raft writers.
rm -f -- "$hit" "$test_dir/release"
run_hold() {
  env LD_PRELOAD="$test_dir/inject.so" SHARDPG_TEST_ISOLATED=1 \
    SHARDPG_FAULT_TARGET="$target" SHARDPG_FAULT_TRIGGER="$trigger" \
    SHARDPG_FAULT_HIT="$hit" SHARDPG_FAULT_MODE=hold_rename \
    SHARDPG_FAULT_RELEASE="$test_dir/release" "$test_dir/probe" rename "$target"
}
run_hold &
holder=$!
for _ in {1..100}; do
  if [[ -f $hit ]] && grep -q '^hold_rename pid=' "$hit"; then break; fi
  kill -0 "$holder" 2>/dev/null || { echo 'FAIL: first holder exited before the barrier' >&2; exit 1; }
  sleep 0.02
done
[[ -f $hit ]] || { echo 'FAIL: first holder did not reach the barrier' >&2; exit 1; }
kill -0 "$holder" 2>/dev/null || { echo 'FAIL: first holder did not wait' >&2; exit 1; }
run_hold
grep -q '^concurrent_before_release pid=' "$hit" || { echo 'FAIL: second writer was not recorded' >&2; exit 1; }
touch "$test_dir/release"
wait "$holder"
holder=
echo 'PASS deterministic rename barrier and concurrent-writer observation'
for mode in rdl_exit_before_sync rdl_exit_after_sync; do
  rm -f -- "$hit"
  printf '%s' 'ffffffffffffffffffffffffffffffff' > "$trigger"
  run_descriptor() {
    env LD_PRELOAD="$test_dir/inject.so" SHARDPG_TEST_ISOLATED=1 \
      SHARDPG_FAULT_TARGET="$target" SHARDPG_FAULT_TRIGGER="$trigger" \
      SHARDPG_FAULT_HIT="$hit" SHARDPG_FAULT_MODE="$mode" \
      "$test_dir/probe" "${1:-rdl_descriptor}" "$target"
  }
  run_descriptor
  [[ ! -e "$hit" && -f "$trigger" ]]
  printf '%s' '0123456789abcdef0123456789abcdef' > "$trigger"
  rc=0
  run_descriptor || rc=$?
  [[ $rc == 86 && ! -e "$trigger" ]]
  grep -q "^$mode pid=" "$hit"
  run_descriptor
  [[ $(wc -l < "$hit") == 1 ]]
  printf '%s' '0123456789abcdef0123456789abcdef' > "$trigger"
  SHARDPG_FAULT_DTX_PREPARE_ONLY=1 run_descriptor
  [[ -e "$trigger" ]]
  rc=0
  SHARDPG_FAULT_DTX_PREPARE_ONLY=1 run_descriptor rdl_prepare || rc=$?
  [[ $rc == 86 && ! -e "$trigger" && $(wc -l < "$hit") == 2 ]]
  printf '%s' '0123456789abcdef0123456789abcdef' > "$trigger"
  SHARDPG_FAULT_FOLLOWER_APPEND=1 SHARDPG_FAULT_DTX_PREPARE_ONLY=1 run_descriptor rdl_prepare
  [[ -e "$trigger" ]]
  rc=0
  SHARDPG_FAULT_FOLLOWER_APPEND=1 SHARDPG_FAULT_DTX_PREPARE_ONLY=1 run_descriptor rdl_follower_prepare || rc=$?
  [[ $rc == 86 && ! -e "$trigger" && $(wc -l < "$hit") == 3 ]]
  echo "PASS $mode selects the original descriptor and fires once"
done
echo 'PASS fault injector self-test (does not test Raft behavior)'
