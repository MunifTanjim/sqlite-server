#!/usr/bin/env bash
# Builds libturso_sqlite3 from upstream Turso source into lib/<goos>_<goarch>/.
set -euo pipefail

TURSO_REF="${TURSO_REF:-v0.8.4}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
default_src="$root/.cache/turso-src"
TURSO_SRC="${TURSO_SRC:-$default_src}"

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

platform="$(go env GOOS)_$(go env GOARCH)"
case "$(go env GOOS)" in
  darwin) ext=dylib ;;
  *) ext=so ;;
esac

dest="$root/lib/$platform"
mkdir -p "$dest"
cp "$TURSO_SRC/target/release/libturso_sqlite3.$ext" "$dest/"
echo "$TURSO_REF" > "$dest/TURSO_REF"
echo "built $dest/libturso_sqlite3.$ext ($TURSO_REF)"
