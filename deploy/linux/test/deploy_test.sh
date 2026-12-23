#!/usr/bin/env bash
# Tests setup.sh and install.sh unprivileged: every path lives under a
# temporary ROOT, systemctl is replaced by `true`, and mkfs and blkid are
# stubs. Nothing touches real devices, /etc or systemd.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

fails=0
check() { # check DESCRIPTION COMMAND...
  local desc="$1"
  shift
  if "$@" >/dev/null 2>&1; then
    echo "ok   $desc"
  else
    echo "FAIL $desc"
    fails=$((fails + 1))
  fi
}
fails_with() { ! "$@"; }
eq() { [ "$1" = "$2" ]; }

make_tarball() { # make_tarball VERSION OUT [corrupt]
  local v="$1" out="$2" d="$work/pkg-$1"
  rm -rf "$d"
  mkdir -p "$d/sqlite-server-$v/bin" "$d/sqlite-server-$v/lib/linux_amd64"
  printf '#!/bin/sh\necho %s\n' "$v" >"$d/sqlite-server-$v/bin/sqlite-server"
  chmod +x "$d/sqlite-server-$v/bin/sqlite-server"
  echo lib >"$d/sqlite-server-$v/lib/linux_amd64/libsqlite_server_sqlite3.so"
  tar -czf "$out" -C "$d" "sqlite-server-$v"
  if [ "${3:-}" = corrupt ]; then
    head -c 100 "$out" >"$out.part"
    mv "$out.part" "$out"
  fi
}

# --- install.sh ---
export ROOT="$work/root-install"
export SYSTEMCTL=true ARCH=amd64 READYZ_URL=""
mkdir -p "$ROOT"
make_tarball 1.0.0 "$work/v1.tar.gz"
make_tarball 1.1.0 "$work/v11.tar.gz"
make_tarball 2.0.0 "$work/v2-bad.tar.gz" corrupt
rel="$ROOT/opt/sqlite-server/releases"
cur="$ROOT/opt/sqlite-server/current"

check "install: first install succeeds" "$here/install.sh" "$work/v1.tar.gz"
check "install: release directory created" test -x "$rel/1.0.0/bin/sqlite-server"
check "install: current points at the release" eq "$(readlink "$cur")" "releases/1.0.0"
check "install: current resolves to the binary" test -x "$cur/bin/sqlite-server"
check "install: library is in the release" test -f "$cur/lib/linux_amd64/libsqlite_server_sqlite3.so"

touch "$rel/1.0.0/marker"
check "install: same version again succeeds" "$here/install.sh" "$work/v1.tar.gz"
check "install: same version leaves the directory untouched" test -f "$rel/1.0.0/marker"
check "install: no temporary directories left" eq "$(find "$rel" -maxdepth 1 -name '.unpack.*' | wc -l)" 0

check "install: corrupt tarball fails" fails_with "$here/install.sh" "$work/v2-bad.tar.gz"
check "install: corrupt tarball keeps current" eq "$(readlink "$cur")" "releases/1.0.0"
check "install: corrupt tarball leaves no release" test ! -e "$rel/2.0.0"
check "install: missing tarball fails" fails_with "$here/install.sh" "$work/none.tar.gz"
check "install: no argument fails" fails_with "$here/install.sh"

check "install: upgrade succeeds" "$here/install.sh" "$work/v11.tar.gz"
check "install: upgrade moves current" eq "$(readlink "$cur")" "releases/1.1.0"
check "install: previous release kept" test -x "$rel/1.0.0/bin/sqlite-server"
check "install: rollback by reinstalling the old version" "$here/install.sh" "$work/v1.tar.gz"
check "install: rollback moves current back" eq "$(readlink "$cur")" "releases/1.0.0"

# systemctl restart is invoked
log="$work/systemctl.log"
printf '#!/bin/sh\necho "$@" >>%s\n' "$log" >"$work/systemctl-stub"
chmod +x "$work/systemctl-stub"
SYSTEMCTL="$work/systemctl-stub" "$here/install.sh" "$work/v11.tar.gz" >/dev/null 2>&1
check "install: restarts the unit" grep -qx 'restart sqlite-server' "$log"

check "install: wrong architecture fails" fails_with env ARCH=arm64 "$here/install.sh" "$work/v11.tar.gz"
check "install: wrong architecture keeps current" eq "$(readlink "$cur")" "releases/1.1.0"
mkdir -p "$work/ready" && : >"$work/ready/ok"
check "install: waits for readiness (ready)" env READYZ_URL="file://$work/ready/ok" READYZ_TIMEOUT=3 "$here/install.sh" "$work/v11.tar.gz"
check "install: fails when never ready" fails_with env READYZ_URL="file://$work/ready/missing" READYZ_TIMEOUT=2 "$here/install.sh" "$work/v11.tar.gz"
check "install: not-ready message has a rollback hint" grep -q 'roll back' <(env READYZ_URL="file://$work/ready/missing" READYZ_TIMEOUT=1 "$here/install.sh" "$work/v11.tar.gz" 2>&1)

# --- setup.sh ---
export SYSTEMCTL=true
unset MKFS BLKID

export ROOT="$work/root-setup"
mkdir -p "$ROOT"
check "setup: runs without devices" "$here/setup.sh"
check "setup: data directory created" test -d "$ROOT/var/lib/sqlite-server"
check "setup: temp directory created" test -d "$ROOT/var/lib/sqlite-server-tmp"
check "setup: unit installed" cmp -s "$here/sqlite-server.service" "$ROOT/etc/systemd/system/sqlite-server.service"
check "setup: Caddyfile installed" test -s "$ROOT/etc/caddy/Caddyfile"
check "setup: env file created" test -f "$ROOT/etc/sqlite-server/env"
echo "SQLITE_SERVER_ADMIN_TOKEN=keepme" >>"$ROOT/etc/sqlite-server/env"
check "setup: second run succeeds" "$here/setup.sh"
check "setup: second run keeps the env file" grep -q keepme "$ROOT/etc/sqlite-server/env"
check "setup: no fstab entries without devices" test ! -s "$ROOT/etc/fstab"

check "setup: --domain fills the Caddyfile" "$here/setup.sh" --domain db.example.test
check "setup: --domain value written" grep -q '^db.example.test {' "$ROOT/etc/caddy/Caddyfile"
check "setup: rerun without --domain keeps the Caddyfile" "$here/setup.sh"
check "setup: kept Caddyfile still has the domain" grep -q '^db.example.test {' "$ROOT/etc/caddy/Caddyfile"
cat >"$ROOT/etc/caddy/Caddyfile" <<'CADDY'
:80 {
	root * /usr/share/caddy
	file_server
}
CADDY
check "setup: Debian default Caddyfile is replaced" "$here/setup.sh"
check "setup: replacement is ours" grep -q 'reverse_proxy 127.0.0.1:8080' "$ROOT/etc/caddy/Caddyfile"
check "setup: bad option fails" fails_with "$here/setup.sh" --nope
check "setup: invalid domain fails" fails_with "$here/setup.sh" --domain 'a/b;c'

# Stubs: mkfs records calls and writes a filesystem into the device file;
# blkid reports from the device file (BLKID_RC and BLKID_ERR force failures);
# wipefs reports WIPEFS_OUT; findmnt reports FINDMNT_OUT.
cat >"$work/mkfs-stub" <<STUB
#!/bin/sh
dev=""
for a in "\$@"; do dev="\$a"; done
echo "\$dev" >>"$work/mkfs.log"
printf 'TYPE=ext4\nUUID=1111-aaaa\n' >"\$dev"
STUB
cat >"$work/blkid-stub" <<'STUB'
#!/bin/sh
dev=""
mode=export
for a in "$@"; do
  case "$a" in
    value) mode=value ;;
    -s|-p|-o|UUID|export) ;;
    *) dev="$a" ;;
  esac
done
if [ -n "${BLKID_ERR:-}" ]; then echo "$BLKID_ERR" >&2; fi
if [ -n "${BLKID_RC:-}" ]; then exit "$BLKID_RC"; fi
[ -s "$dev" ] || exit 2
if [ "$mode" = value ]; then
  sed -n 's/^UUID=//p' "$dev"
else
  cat "$dev"
fi
STUB
# shellcheck disable=SC2016
printf '#!/bin/sh\n[ -z "${WIPEFS_OUT:-}" ] || echo "$WIPEFS_OUT"\n' >"$work/wipefs-stub"
# shellcheck disable=SC2016
printf '#!/bin/sh\n[ -z "${FINDMNT_OUT:-}" ] || echo "$FINDMNT_OUT"\n' >"$work/findmnt-stub"
chmod +x "$work/mkfs-stub" "$work/blkid-stub" "$work/wipefs-stub" "$work/findmnt-stub"
export MKFS="$work/mkfs-stub" BLKID="$work/blkid-stub" WIPEFS="$work/wipefs-stub" FINDMNT="$work/findmnt-stub"
formats() { grep -c "^$1$" "$work/mkfs.log" 2>/dev/null || true; }

export ROOT="$work/root-dev"
mkdir -p "$ROOT"
empty="$work/empty-dev"
: >"$empty"
check "setup: empty device is formatted" "$here/setup.sh" --data-device "$empty"
check "setup: mkfs ran once on the empty device" eq "$(formats "$empty")" 1
check "setup: fstab line has UUID, noatime, nofail" grep -qx 'UUID=1111-aaaa /var/lib/sqlite-server ext4 defaults,noatime,nofail,x-systemd.device-timeout=30s 0 2' "$ROOT/etc/fstab"
check "setup: second run succeeds" "$here/setup.sh" --data-device "$empty"
check "setup: second run does not format again" eq "$(wc -l <"$work/mkfs.log")" 1
check "setup: second run keeps one fstab line" eq "$(wc -l <"$ROOT/etc/fstab")" 1

ext="$work/ext4-dev"
printf 'TYPE=ext4\nUUID=3333-cccc\n' >"$ext"
check "setup: ext4 device is kept" "$here/setup.sh" --tmp-device "$ext"
check "setup: ext4 device was not formatted" eq "$(formats "$ext")" 0
check "setup: ext4 device gets its fstab line" grep -q '^UUID=3333-cccc /var/lib/sqlite-server-tmp ext4 ' "$ROOT/etc/fstab"

xfs="$work/xfs-dev"
printf 'TYPE=xfs\nUUID=2222-bbbb\n' >"$xfs"
cp "$xfs" "$work/xfs-before"
lines_before="$(wc -l <"$ROOT/etc/fstab")"
check "setup: non-ext4 device is refused" fails_with "$here/setup.sh" --tmp-device "$xfs"
check "setup: non-ext4 device not formatted" eq "$(formats "$xfs")" 0
check "setup: non-ext4 device unchanged" cmp -s "$xfs" "$work/xfs-before"
check "setup: non-ext4 device adds no fstab line" eq "$(wc -l <"$ROOT/etc/fstab")" "$lines_before"

parted="$work/parted-dev"
printf 'PTTYPE=gpt\n' >"$parted"
check "setup: partitioned device is refused" fails_with "$here/setup.sh" --tmp-device "$parted"
check "setup: partitioned device not formatted" eq "$(formats "$parted")" 0
check "setup: partition message" grep -q 'pass the partition' <("$here/setup.sh" --tmp-device "$parted" 2>&1)

# blkid failures must not look like an empty device. Each case runs in a
# fresh ROOT without fstab entries, so only the probe guards can stop it.
probe_case() { # probe_case NAME EXPECTED_MESSAGE ENV...
  local name="$1" msg="$2" out dev="$work/probe-$1-dev"
  shift 2
  : >"$dev"
  out="$(ROOT="$work/root-probe-$name" env "$@" "$here/setup.sh" --tmp-device "$dev" 2>&1)"
  local rc=$?
  check "setup: $name aborts" test "$rc" -ne 0
  check "setup: $name reports the reason" grep -q "$msg" <<<"$out"
  check "setup: $name never ran mkfs" eq "$(formats "$dev")" 0
  check "setup: $name adds no fstab line" test ! -s "$work/root-probe-$name/etc/fstab"
}
probe_case blkid-exit8 'blkid could not probe' BLKID_RC=8
probe_case blkid-stderr 'blkid could not probe' BLKID_RC=2 BLKID_ERR="cannot open"
probe_case wipefs-signature 'wipefs reports a signature' WIPEFS_OUT="0x438 ext4"
fresh="$work/fresh-dev"
: >"$fresh"
check "setup: a truly empty device still formats in a fresh ROOT" env ROOT="$work/root-fresh" "$here/setup.sh" --tmp-device "$fresh"
check "setup: fresh device was formatted" eq "$(formats "$fresh")" 1

# an already-mounted device
mounted="$work/mounted-dev"
printf 'TYPE=ext4\nUUID=4444-dddd\n' >"$mounted"
check "setup: device mounted at its target succeeds" env FINDMNT_OUT=/var/lib/sqlite-server-tmp ROOT="$work/root-mounted" "$here/setup.sh" --tmp-device "$mounted"
check "setup: pre-mounted device gets exactly one fstab line" eq "$(grep -c '^UUID=4444-dddd /var/lib/sqlite-server-tmp ext4 ' "$work/root-mounted/etc/fstab")" 1
check "setup: pre-mounted device not formatted" eq "$(formats "$mounted")" 0
check "setup: pre-mounted rerun keeps one fstab line" env FINDMNT_OUT=/var/lib/sqlite-server-tmp ROOT="$work/root-mounted" "$here/setup.sh" --tmp-device "$mounted"
check "setup: pre-mounted rerun still one line" eq "$(wc -l <"$work/root-mounted/etc/fstab")" 1
mx="$work/mounted-xfs-dev"
printf 'TYPE=xfs\nUUID=6666-ffff\n' >"$mx"
check "setup: pre-mounted non-ext4 device aborts" fails_with env FINDMNT_OUT=/var/lib/sqlite-server-tmp ROOT="$work/root-mounted-xfs" "$here/setup.sh" --tmp-device "$mx"
check "setup: device mounted elsewhere aborts" fails_with env FINDMNT_OUT=/mnt/other "$here/setup.sh" --tmp-device "$mounted"
check "setup: unresolvable device fails" fails_with "$here/setup.sh" --tmp-device "$work/no-such-dir/dev"

# the mountpoint belongs to another UUID already
other="$work/other-dev"
printf 'TYPE=ext4\nUUID=5555-eeee\n' >"$other"
check "setup: mountpoint owned by another UUID aborts" fails_with "$here/setup.sh" --data-device "$other"
e2="$work/fail2-dev"
: >"$e2"
check "setup: empty device with an occupied mountpoint is not formatted" fails_with "$here/setup.sh" --data-device "$e2"
check "setup: occupied-mountpoint device not formatted" eq "$(formats "$e2")" 0
unset MKFS BLKID WIPEFS FINDMNT

# --- static checks ---
if command -v shellcheck >/dev/null 2>&1; then
  check "shellcheck: setup.sh install.sh and this test" shellcheck "$here/setup.sh" "$here/install.sh" "$here/test/deploy_test.sh"
else
  echo "skip shellcheck: not installed"
fi

if command -v systemd-analyze >/dev/null 2>&1; then
  # Verify against a copy whose ExecStart and EnvironmentFile exist.
  vdir="$work/verify"
  mkdir -p "$vdir"
  printf '#!/bin/sh\n' >"$vdir/sqlite-server"
  chmod +x "$vdir/sqlite-server"
  : >"$vdir/env"
  sed -e "s|/opt/sqlite-server/current/bin/sqlite-server|$vdir/sqlite-server|" \
    -e "s|^EnvironmentFile=.*|EnvironmentFile=$vdir/env|" \
    -e '/^User=/d' -e '/^Group=/d' \
    "$here/sqlite-server.service" >"$vdir/sqlite-server.service"
  check "systemd-analyze verify: unit" systemd-analyze verify "$vdir/sqlite-server.service"
else
  echo "skip systemd-analyze: not installed"
fi

if [ "$fails" -ne 0 ]; then
  echo "$fails check(s) failed"
  exit 1
fi
echo "all checks passed"
