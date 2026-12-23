#!/usr/bin/env bash
# Builds dist/sqlite-server-<version>-linux-<arch>.tar.gz for linux/amd64, and
# for linux/arm64 when lib/linux_arm64/libsqlite_server_sqlite3.so exists.
# DIST overrides the output directory. Refuses a dirty tree unless ALLOW_DIRTY=1.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

GLIBC_MAX=2.36
LIB=libsqlite_server_sqlite3.so

if ! command -v objdump >/dev/null; then
  echo "release: objdump (binutils) is required for the glibc check" >&2
  exit 1
fi

if [ "${ALLOW_DIRTY:-}" != 1 ] && [ -n "$(git status --porcelain)" ]; then
  echo "release: the working tree is dirty; commit or stash, or set ALLOW_DIRTY=1" >&2
  exit 1
fi

version="$(git describe --tags --always --dirty)"
case "$version" in
  */*) echo "release: version $version contains '/'; check out a tag or a commit" >&2; exit 1 ;;
esac
mtime="$(git log -1 --format=%cI)"
dist="${DIST:-$root/dist}"
mkdir -p "$dist"

work="$(mktemp -d "$dist/.release.XXXXXX")"
trap 'rm -rf "$work"' EXIT

check_glibc() {
  local lib="$1" syms worst
  syms="$(objdump -T "$lib")"
  worst="$(grep -o 'GLIBC_[0-9][0-9.]*' <<<"$syms" | sed 's/^GLIBC_//' | sort -uV | tail -n 1 || true)"
  if [ -z "$worst" ]; then
    echo "release: $lib has no GLIBC_ versioned symbols; cannot check the glibc requirement" >&2
    exit 1
  fi
  if [ "$(printf '%s\n%s\n' "$worst" "$GLIBC_MAX" | sort -V | tail -n 1)" != "$GLIBC_MAX" ]; then
    echo "release: $lib needs GLIBC_$worst, above the supported $GLIBC_MAX" >&2
    exit 1
  fi
}

archs=(amd64)
[ -f "lib/linux_arm64/$LIB" ] && archs+=(arm64)

for arch in "${archs[@]}"; do
  lib="lib/linux_$arch/$LIB"
  if [ ! -f "$lib" ]; then
    echo "release: $lib is missing (run make engine)" >&2
    exit 1
  fi
  check_glibc "$lib"
  ./scripts/third-party-licenses.sh "$arch" > "$work/notices-$arch"

  name="sqlite-server-$version-linux-$arch"
  stage="$work/stage-$arch"
  top="$stage/sqlite-server-$version"
  mkdir -p "$top/bin" "$top/lib/linux_$arch"
  CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath \
    -ldflags "-X github.com/MunifTanjim/sqlite-server/internal/version.Version=$version" \
    -o "$top/bin/sqlite-server" ./cmd/sqlite-server
  cp "$lib" "$top/lib/linux_$arch/$LIB"
  cp LICENSE "$top/LICENSE"
  cp "$work/notices-$arch" "$top/THIRD_PARTY_LICENSES"
  tar --sort=name --mode='u+rwX,go+rX,go-w' --owner=0 --group=0 --numeric-owner --mtime="$mtime" \
    -C "$stage" -czf "$work/$name.tar.gz" "sqlite-server-$version"
  mv "$work/$name.tar.gz" "$dist/$name.tar.gz"
  echo "$dist/$name.tar.gz"
done
