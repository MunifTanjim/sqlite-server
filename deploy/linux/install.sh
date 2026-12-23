#!/usr/bin/env bash
# Installs a release tarball built by `make release`:
#   install.sh <tarball>
# Unpacks to /opt/sqlite-server/releases/<version>, points
# /opt/sqlite-server/current at it and restarts sqlite-server.
# ROOT=<dir> prefixes every path; SYSTEMCTL=<cmd> replaces systemctl; ARCH
# (amd64 or arm64) replaces the host architecture; READYZ_URL (default
# http://127.0.0.1:8080/readyz, empty disables) and READYZ_TIMEOUT (seconds,
# default 30) control the post-restart readiness wait. The overrides are for
# tests.
set -euo pipefail

ROOT="${ROOT:-}"
SYSTEMCTL="${SYSTEMCTL:-systemctl}"
READYZ_URL="${READYZ_URL-http://127.0.0.1:8080/readyz}"
READYZ_TIMEOUT="${READYZ_TIMEOUT:-30}"
if [ -z "${ARCH:-}" ]; then
  case "$(uname -m)" in
    x86_64) ARCH=amd64 ;;
    aarch64 | arm64) ARCH=arm64 ;;
    *) ARCH="$(uname -m)" ;;
  esac
fi

if [ "$#" -ne 1 ]; then
  echo "usage: install.sh <tarball>" >&2
  exit 2
fi
tarball="$1"

if [ -z "$ROOT" ] && [ "$(id -u)" -ne 0 ]; then
  echo "install.sh: run as root" >&2
  exit 1
fi

base="$ROOT/opt/sqlite-server"
releases="$base/releases"

# Listing reads the whole archive, so a truncated or corrupt file fails here.
listing="$(tar -tzf "$tarball")"
top="${listing%%/*}"
case "$top" in
  sqlite-server-?*) ;;
  *)
    echo "install.sh: $tarball does not unpack to sqlite-server-<version>/" >&2
    exit 1
    ;;
esac
version="${top#sqlite-server-}"
if ! grep -q "^$top/lib/linux_$ARCH/" <<<"$listing"; then
  echo "install.sh: $tarball has no lib/linux_$ARCH: wrong architecture for this host" >&2
  exit 1
fi

mkdir -p "$releases"
if [ -d "$releases/$version" ]; then
  echo "release $version already unpacked"
else
  tmp="$(mktemp -d "$releases/.unpack.XXXXXX")"
  trap 'rm -rf "$tmp"' EXIT
  tar --no-same-owner -xzf "$tarball" -C "$tmp"
  if [ ! -x "$tmp/$top/bin/sqlite-server" ]; then
    echo "install.sh: $tarball has no bin/sqlite-server" >&2
    exit 1
  fi
  sync -f "$tmp/$top" 2>/dev/null || sync
  mv -T "$tmp/$top" "$releases/$version"
fi

if [ "$(readlink "$base/current" 2>/dev/null || true)" != "releases/$version" ]; then
  ln -sfn "releases/$version" "$base/current.new"
  mv -T "$base/current.new" "$base/current"
fi

# shellcheck disable=SC2086
$SYSTEMCTL restart sqlite-server

if [ -n "$READYZ_URL" ] && ! command -v curl >/dev/null 2>&1; then
  echo "install.sh: curl not found; skipping the readiness check" >&2
  READYZ_URL=""
fi
if [ -n "$READYZ_URL" ]; then
  ready=false
  for ((n = 0; n < READYZ_TIMEOUT; n++)); do
    if curl -fsS -o /dev/null --max-time 2 "$READYZ_URL" 2>/dev/null; then
      ready=true
      break
    fi
    sleep 1
  done
  if ! $ready; then
    echo "install.sh: $READYZ_URL not ready after ${READYZ_TIMEOUT}s; check: journalctl -u sqlite-server" >&2
    echo "to roll back: run install.sh with the previous release tarball, or re-point $base/current and restart" >&2
    exit 1
  fi
fi
echo "sqlite-server $version installed and restarted"
