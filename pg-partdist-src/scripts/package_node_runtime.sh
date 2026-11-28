#!/usr/bin/env bash
# Package one qualified PostgreSQL/Citus/ShardPG installation on its build OS.
set -euo pipefail
export LC_ALL=C
umask 022
die() { echo "package_node_runtime: $*" >&2; exit 1; }
[[ $# == 2 ]] || die 'usage: package_node_runtime.sh PG_INSTALL OUTPUT.deb'
prefix=$(realpath -e -- "$1")
output=$(realpath -e -- "$(dirname -- "$2")")/$(basename -- "$2")
scripts=$(dirname "$(realpath -- "$0")")
[[ "$output" == *.deb && ! -e "$output" && ! -L "$output" ]] || die 'choose a new .deb file'
[[ "$output" != "$prefix/"* ]] || die 'place the release outside the installation being packaged'
for name in postgres pg_config initdb pg_ctl pg_controldata psql pg_raft_initdb pg_raft_init_history pg_raft_node_genesis; do
    [[ -x "$prefix/bin/$name" ]] || die "missing $prefix/bin/$name"
done
for file in lib/libpq.so.5 share/postgresql/postgres.bki share/postgresql/postgresql.conf.sample; do
    [[ -s "$prefix/$file" ]] || die "missing $file"
done
for name in citus pg_partdist pg_raft; do
    [[ -s "$prefix/lib/postgresql/$name.so" &&
       -s "$prefix/share/postgresql/extension/$name.control" ]] || die "incomplete extension: $name"
    # Citus can install a base version and apply its upgrade chain to reach
    # the default. Upgrade scripts alone cannot install an extension.
    base_sql=
    for sql in "$prefix/share/postgresql/extension/$name"--*.sql; do
        suffix=${sql##*/"$name"--}
        if [[ "$suffix" != *--* && -s "$sql" ]]; then base_sql=$sql; break; fi
    done
    [[ -n "$base_sql" ]] || die "missing installation SQL for $name"
done
bash "$scripts/check_pg_install_patched.sh" "$prefix"
pgversion=$("$prefix/bin/postgres" --version)
[[ "$pgversion" =~ ^postgres\ \(PostgreSQL\)\ ([0-9]+\.[0-9]+)$ ]] || die "unknown PostgreSQL version: $pgversion"
pgversion=${BASH_REMATCH[1]}
. /etc/os-release
platform=$ID/${VERSION_ID:?missing OS version}
arch=$(dpkg --print-architecture)

work=$(mktemp -d -- "$(dirname "$output")/.shardpg-package.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
cd "$work"
pkg=$work/debian/shardpg-runtime
root=$pkg/opt/shardpg
runtime=$root/runtime
mkdir -p "$pkg/DEBIAN" "$pkg/usr/bin" "$root/bin" "$runtime"
# Select the installation trees. PGDATA and site configuration live separately.
tar -C "$prefix" --exclude=__pycache__ --exclude='*.pyc' -cf - bin include lib share | tar -C "$runtime" -xf -
while IFS= read -r -d '' link; do
    [[ "$(readlink -- "$link")" != /* && "$(realpath -e -- "$link")" == "$runtime/"* ]] ||
        die "link outside the packaged installation: $link"
done < <(find "$runtime" -type l -print0)
install -m 0755 "$scripts"/../tools/shardpgctl/{shardpgctl,shardpgctl.py} "$runtime/bin/"
chmod -R a-s,go-w,a+rX "$runtime"

# The original executables and libraries stay byte-identical. Launching a
# relocated build must also resolve libpq from this release after a restart.
cat > "$root/run" <<'LAUNCH'
#!/bin/sh
runtime=/opt/shardpg/runtime
export LD_LIBRARY_PATH="$runtime/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PATH="/opt/shardpg/bin:$PATH"
exec "$runtime/bin/${0##*/}" "$@"
LAUNCH
chmod 0755 "$root/run"
for program in "$runtime"/bin/*; do
    name=${program##*/}
    if [[ "$name" == *.py ]]; then ln -s "../runtime/bin/$name" "$root/bin/$name"
    else ln -s ../run "$root/bin/$name"; fi
done
for directory in include lib share; do ln -s "runtime/$directory" "$root/$directory"; done
ln -s /opt/shardpg/bin/shardpgctl "$pkg/usr/bin/shardpgctl"
(cd "$pkg"; find opt usr -type l -printf '%p\t%l\n' | sort > "$root/runtime.links")

# Let the distribution calculate ABI-versioned dependencies for every ELF,
# including loaded server extensions. The private libraries ship in this deb.
cat > debian/control <<'CONTROL'
Source: shardpg-runtime
Maintainer: ShardPG Build <root@localhost>

Package: shardpg-runtime
Architecture: any
Description: ShardPG node runtime
CONTROL
for lib in "$runtime"/lib/*.so.*; do
    [[ ! -L "$lib" ]] || continue
    soname=$(objdump -p "$lib" | awk '$1=="SONAME" {print $2}')
    [[ "$soname" =~ ^(.+)\.so\.([0-9]+)$ ]] || die "unknown shared library SONAME: $lib"
    echo "${BASH_REMATCH[1]} ${BASH_REMATCH[2]} shardpg-runtime"
done > debian/shlibs.local
elf=()
while IFS= read -r -d '' path; do
    if readelf -h "$path" >/dev/null 2>&1; then elf+=("-e$path"); fi
done < <(find "$runtime/bin" "$runtime/lib" -type f \( -perm /111 -o -name '*.so' -o -name '*.so.*' \) -print0)
libs=$(dpkg-shlibdeps -O -xshardpg-runtime "-l$runtime/lib" "${elf[@]}")
[[ "$libs" == shlibs:Depends=?* ]] || die 'could not resolve native runtime dependencies'
depends="passwd, python3 (>= 3.10), ${libs#shlibs:Depends=}"

install -m 0755 "$scripts"/../tools/shardpgctl/debian/{preinst,postinst} "$pkg/DEBIAN/"
(cd "$pkg"; find opt usr -type f -print0 | sort -z | xargs -0 md5sum > DEBIAN/md5sums)
build=$( { printf '%s\n' "$platform" "$arch" "$depends"
           tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -C "$pkg" -cf - .
         } | sha256sum)
version="$pgversion+${build:0:32}"
cat > "$pkg/DEBIAN/control" <<CONTROL
Package: shardpg-runtime
Version: $version
Architecture: $arch
Maintainer: ShardPG Build <root@localhost>
Depends: $depends
Shardpg-Platform: $platform
Description: Patched PostgreSQL, Citus, pg_partdist, pg_raft and ShardPG node tools
CONTROL
SOURCE_DATE_EPOCH=1 dpkg-deb --root-owner-group --build "$pkg" "$work/runtime.deb"
ln -- "$work/runtime.deb" "$output"
sha256sum -- "$output"
