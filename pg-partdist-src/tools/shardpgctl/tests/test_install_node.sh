#!/usr/bin/env bash
# Usage: test_install_node.sh /path/to/ubuntu-22.04-amd64-release.deb
set -euo pipefail
deb=$(realpath -e -- "${1:?provide the .deb to test}")
launcher=$(realpath "$(dirname "$0")/../shardpgctl")
digest=$(sha256sum "$deb" | cut -d' ' -f1)
docker run --rm -i -v "$deb:/release/runtime.deb:ro" -v "$launcher:/release/shardpgctl:ro" \
    --entrypoint sh "${BASE_IMAGE:-ubuntu:22.04}" -es -- "$digest" <<'TEST'
test ! -e /opt/shardpg
if command -v python3 || command -v psql || getent passwd postgres; then
    echo 'fixture already contains node software or account' >&2
    exit 1
fi
PATH=/missing /release/shardpgctl install-node --help
install_node() { /release/shardpgctl install-node --package /release/runtime.deb --sha256 "$1"; }
reject() { if install_node "$1"; then echo 'expected install-node to refuse' >&2; exit 1; fi; }
reject ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff
test ! -e /opt/shardpg
mkdir /opt/shardpg
touch /opt/shardpg/existing
if dpkg --unpack /release/runtime.deb; then exit 1; fi
test -f /opt/shardpg/existing
rm /opt/shardpg/existing
rmdir /opt/shardpg
install_node "$1"
test -z "$(ls -A /var/lib/shardpg)"
test "$(stat -c %U /var/lib/shardpg)" = postgres
python3 -c 'import sys; assert sys.version_info >= (3,10)'
shardpgctl --help >/dev/null
test -x /opt/shardpg/bin/pg_raft_initdb
install_node "$1" | grep '^already_installed '
# Repeating the command on a used host must leave its data intact.
touch /var/lib/shardpg/preserved
rm /opt/shardpg/bin/pg_ctl
reject "$1"
test -f /var/lib/shardpg/preserved
TEST
