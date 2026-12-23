#!/usr/bin/env bash
# Builds the engine library into lib/<goos>_<goarch>/.
#   ENGINE=sqlite (default): upstream SQLite plus the vendored row-count patch,
#     as libsqlite_server_sqlite3.
#   ENGINE=turso: libturso_sqlite3 from upstream Turso source.
set -euo pipefail

ENGINE="${ENGINE:-sqlite}"
TURSO_REF="${TURSO_REF:-v0.8.4}"
SQLITE_VER=3.54.1
SQLITE_SHA256=e5e6d096b07b0b7316b10d847afdd5b248b1c78724a4e21ac6c0f768d7619326
SQLITE_URL=https://github.com/sqlite/sqlite/tarball/refs/tags/version-$SQLITE_VER
# The build is skipped when SQLITE_VERSION matches this value. Bump it whenever
# the patch, the SQLite version or the build flags change.
SQLITE_ID="$SQLITE_VER+row-counts-8cd68e7-u64"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
default_src="$root/.cache/turso-src"
TURSO_SRC="${TURSO_SRC:-$default_src}"

platform="$(go env GOOS)_$(go env GOARCH)"
case "$(go env GOOS)" in
  darwin) ext=dylib ;;
  *) ext=so ;;
esac
dest="$root/lib/$platform"

# Reads `otool -L` output on stdin and prints disallowed dependencies. The first
# line is the file path and the second is the library's own install name.
otool_bad_deps() {
  tail -n +3 | awk '{print $1}' |
    grep -Ev '^$|^(/usr/lib/libSystem\.B\.dylib|/usr/lib/libm\.dylib)$' || true
}

# Fails if the library depends on anything besides system libc, libm, the
# loader and (older glibc) libpthread/libdl; libSystem on macOS.
check_deps() {
  local lib="$1" deps bad
  if [ "$(go env GOOS)" = darwin ]; then
    bad="$(otool -L "$lib" | otool_bad_deps)"
  else
    deps="$(readelf -d "$lib" | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p')"
    bad="$(printf '%s\n' "$deps" | grep -Ev '^$|^(libc\.so\.[0-9]+|libm\.so\.[0-9]+|libpthread\.so\.[0-9]+|libdl\.so\.[0-9]+|ld-linux[^ ]*\.so\.[0-9]+|ld-musl[^ ]*\.so\.[0-9]+)$' || true)"
  fi
  if [ -n "$bad" ]; then
    echo "error: $lib has unexpected dependencies:" >&2
    printf '%s\n' "$bad" >&2
    return 1
  fi
}

build_sqlite() {
  if [ "$(cat "$dest/SQLITE_VERSION" 2>/dev/null || true)" = "$SQLITE_ID" ] &&
    [ -f "$dest/libsqlite_server_sqlite3.$ext" ]; then
    echo "$dest/libsqlite_server_sqlite3.$ext is up to date ($SQLITE_ID)"
    return
  fi
  local tool inspect=readelf
  [ "$(go env GOOS)" = darwin ] && inspect=otool
  for tool in cc make patch curl tar "$inspect"; do
    if ! command -v "$tool" >/dev/null 2>&1; then
      echo "error: $tool is required to build SQLite (needs cc, make, patch, curl, tar, $inspect)" >&2
      exit 1
    fi
  done

  local cache="$root/.cache/sqlite-src-$SQLITE_VER"
  local tarball="$cache/sqlite-$SQLITE_VER.tar.gz"
  mkdir -p "$cache"
  verify() {
    local sum
    if command -v sha256sum >/dev/null 2>&1; then
      sum="$(sha256sum "$tarball" | cut -d' ' -f1)"
    else
      sum="$(shasum -a 256 "$tarball" | cut -d' ' -f1)"
    fi
    [ "$sum" = "$SQLITE_SHA256" ]
  }
  if [ ! -f "$tarball" ] || ! verify; then
    curl -fsSL -o "$tarball" "$SQLITE_URL"
    if ! verify; then
      rm -f "$tarball"
      echo "error: sha256 mismatch for $SQLITE_URL (expected $SQLITE_SHA256)" >&2
      exit 1
    fi
  fi

  # Global (not local): the EXIT trap runs after the function returns.
  build="$(mktemp -d)"
  trap 'rm -rf "$build"' EXIT
  tar -xzf "$tarball" -C "$build" --strip-components=1
  (
    cd "$build"
    patch -p1 --fuzz=0 --batch < "$root/third_party/sqlite-row-counts/0001-row-counts-plain.patch"
    CFLAGS="-O2 -DSQLITE_THREADSAFE=1 -DSQLITE_ENABLE_FTS5 -DSQLITE_ENABLE_MATH_FUNCTIONS" \
      ./configure --disable-tcl --enable-shared
    make "libsqlite3.$ext" LDFLAGS.zlib=
  )
  check_deps "$build/libsqlite3.$ext"
  mkdir -p "$dest"
  cp "$build/libsqlite3.$ext" "$dest/libsqlite_server_sqlite3.$ext"
  echo "$SQLITE_ID" > "$dest/SQLITE_VERSION"
  echo "built $dest/libsqlite_server_sqlite3.$ext ($SQLITE_ID)"
}

build_turso() {
  export PATH="$HOME/.local/share/cargo/bin:$HOME/.cargo/bin:$PATH"
  if ! command -v cargo >/dev/null 2>&1; then
    echo "error: cargo not found; install Rust from https://rustup.rs" >&2
    exit 1
  fi

  clone() {
    mkdir -p "$(dirname "$TURSO_SRC")"
    git clone --depth 1 --branch "$TURSO_REF" https://github.com/tursodatabase/turso "$TURSO_SRC"
  }

  if [ "$(git -C "$TURSO_SRC" describe --tags 2>/dev/null || true)" != "$TURSO_REF" ]; then
    if [ "$TURSO_SRC" -ef "$default_src" ] || [ "$TURSO_SRC" = "$default_src" ]; then
      # The default cache dir belongs to this script; replace it.
      rm -rf "$default_src"
      clone
    elif [ ! -e "$TURSO_SRC" ] || [ -z "$(ls -A "$TURSO_SRC" 2>/dev/null)" ]; then
      clone
    else
      # Never delete or modify a user-supplied directory.
      echo "error: TURSO_SRC=$TURSO_SRC is not a Turso checkout at tag $TURSO_REF" >&2
      echo "check out $TURSO_REF there (git -C \"$TURSO_SRC\" checkout $TURSO_REF), or unset TURSO_SRC to use $default_src" >&2
      exit 1
    fi
  fi

  (
    cd "$TURSO_SRC"
    CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=symbols \
      cargo build --release -p turso_sqlite3
  )

  mkdir -p "$dest"
  cp "$TURSO_SRC/target/release/libturso_sqlite3.$ext" "$dest/"
  echo "$TURSO_REF" > "$dest/TURSO_REF"
  echo "built $dest/libturso_sqlite3.$ext ($TURSO_REF)"
}

if [ "${CHECK_OTOOL_STDIN:-}" ]; then
  bad="$(otool_bad_deps)"
  [ -z "$bad" ] || { printf '%s\n' "$bad" >&2; exit 1; }
  exit
fi

if [ "${CHECK_DEPS_ONLY:-}" ]; then
  check_deps "$CHECK_DEPS_ONLY"
  exit
fi

case "$ENGINE" in
  sqlite) build_sqlite ;;
  turso) build_turso ;;
  *)
    echo "error: ENGINE=$ENGINE is not valid; use sqlite or turso" >&2
    exit 1
    ;;
esac
