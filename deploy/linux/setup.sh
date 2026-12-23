#!/usr/bin/env bash
# One-time host setup for Debian 12 or Ubuntu, run as root:
#   setup.sh [--data-device DEV] [--tmp-device DEV] [--domain NAME]
# A device is formatted with ext4 only when blkid reports nothing on it.
# ROOT=<dir> prefixes every path; then the steps that change the real system
# (user, ownership, mounting, apt) are skipped. SYSTEMCTL, MKFS, BLKID, WIPEFS
# and FINDMNT replace the commands of those names, for tests.
set -euo pipefail

ROOT="${ROOT:-}"
SYSTEMCTL="${SYSTEMCTL:-systemctl}"
MKFS="${MKFS:-mkfs.ext4}"
BLKID="${BLKID:-blkid}"
WIPEFS="${WIPEFS:-wipefs}"
FINDMNT="${FINDMNT:-findmnt}"

src="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
data_dir=/var/lib/sqlite-server
tmp_dir=/var/lib/sqlite-server-tmp

data_device=""
tmp_device=""
domain=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --data-device) data_device="${2:?--data-device needs a value}"; shift 2 ;;
    --tmp-device) tmp_device="${2:?--tmp-device needs a value}"; shift 2 ;;
    --domain) domain="${2:?--domain needs a value}"; shift 2 ;;
    *) echo "usage: setup.sh [--data-device DEV] [--tmp-device DEV] [--domain NAME]" >&2; exit 2 ;;
  esac
done

if [ -n "$domain" ] && ! [[ "$domain" =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]]; then
  echo "setup.sh: invalid --domain: $domain" >&2
  exit 2
fi

real=false
if [ -z "$ROOT" ]; then
  real=true
  if [ "$(id -u)" -ne 0 ]; then
    echo "setup.sh: run as root" >&2
    exit 1
  fi
fi

# prepare_device DEV MOUNTPOINT: format DEV if it is provably empty, then add
# it to fstab by UUID (once) and mount it. Aborts on anything unexpected.
prepare_device() {
  local dev="$1" mnt="$2" mounted_here=false had_ext4=false realdev targets probe rc errf err uuid entry
  if ! realdev="$(readlink -f "$dev")" || [ -z "$realdev" ]; then
    echo "setup.sh: cannot resolve device path $dev" >&2
    exit 1
  fi
  if $real && [ ! -b "$realdev" ]; then
    echo "setup.sh: $dev is not a block device" >&2
    exit 1
  fi
  if [ ! -e "$realdev" ]; then
    echo "setup.sh: $dev does not exist" >&2
    exit 1
  fi

  targets="$($FINDMNT -n -o TARGET --source "$realdev" 2>/dev/null || true)"
  if [ -n "$targets" ]; then
    if grep -qx "$mnt" <<<"$targets"; then
      echo "$dev is already mounted at $mnt"
      mounted_here=true
    else
      echo "setup.sh: $dev is mounted elsewhere: $targets" >&2
      exit 1
    fi
  fi

  errf="$(mktemp)"
  if probe="$($BLKID -p -o export "$dev" 2>"$errf")"; then rc=0; else rc=$?; fi
  err="$(cat "$errf")"
  rm -f "$errf"

  if [ "$rc" -eq 0 ] && [ -n "$probe" ]; then
    if grep -q '^PTTYPE=' <<<"$probe"; then
      echo "setup.sh: $dev has a partition table: pass the partition or wipe the disk" >&2
      exit 1
    fi
    if ! grep -qx 'TYPE=ext4' <<<"$probe"; then
      echo "setup.sh: $dev holds a filesystem or signature that is not ext4; not touching it" >&2
      exit 1
    fi
    had_ext4=true
    echo "$dev already has an ext4 filesystem; not formatting"
  elif ! $mounted_here && [ "$rc" -eq 2 ] && [ -z "$probe" ] && [ -z "$err" ]; then
    # blkid found no signature. Ask wipefs too before destroying anything.
    if [ -n "$($WIPEFS -n "$dev" 2>&1)" ]; then
      echo "setup.sh: wipefs reports a signature on $dev; not formatting" >&2
      exit 1
    fi
    if [ -f "$ROOT/etc/fstab" ] && awk -v m="$mnt" '$1 !~ /^#/ && $2 == m { f = 1 } END { exit !f }' "$ROOT/etc/fstab"; then
      echo "setup.sh: fstab already mounts a device at $mnt; not formatting $dev" >&2
      exit 1
    fi
    echo "formatting $dev as ext4"
    $MKFS -q "$dev" </dev/null
  else
    echo "setup.sh: blkid could not probe $dev (exit $rc): $err" >&2
    exit 1
  fi

  uuid="$($BLKID -p -s UUID -o value "$dev" 2>/dev/null || true)"
  if [ -z "$uuid" ]; then
    echo "setup.sh: $dev has no filesystem UUID" >&2
    exit 1
  fi
  mkdir -p "$ROOT$mnt" "$ROOT/etc"
  touch "$ROOT/etc/fstab"
  entry="$(awk -v m="$mnt" '$1 !~ /^#/ && $2 == m { print $1; exit }' "$ROOT/etc/fstab")"
  if [ -n "$entry" ] && [ "$entry" != "UUID=$uuid" ]; then
    echo "setup.sh: fstab already mounts $entry at $mnt, not UUID=$uuid" >&2
    exit 1
  fi
  if [ -z "$entry" ]; then
    printf 'UUID=%s %s ext4 defaults,noatime,nofail,x-systemd.device-timeout=30s 0 2\n' "$uuid" "$mnt" >>"$ROOT/etc/fstab"
  fi
  if $real; then
    $mounted_here || mount "$mnt"
    if $had_ext4 || ! $mounted_here; then
      chown -R sqlite-server:sqlite-server "$mnt"
    fi
  fi
}

if $real && ! id sqlite-server >/dev/null 2>&1; then
  useradd --system --home-dir "$data_dir" --no-create-home --shell /usr/sbin/nologin sqlite-server
fi

[ -z "$data_device" ] || prepare_device "$data_device" "$data_dir"
[ -z "$tmp_device" ] || prepare_device "$tmp_device" "$tmp_dir"

mkdir -p "$ROOT$data_dir" "$ROOT$tmp_dir" "$ROOT/etc/sqlite-server" \
  "$ROOT/opt/sqlite-server/releases" "$ROOT/etc/systemd/system" "$ROOT/etc/caddy"
if $real; then
  chown sqlite-server:sqlite-server "$data_dir" "$tmp_dir"
  chmod 0750 "$data_dir" "$tmp_dir"
  chown root:sqlite-server /etc/sqlite-server
  chmod 0750 /etc/sqlite-server
fi

if [ ! -e "$ROOT/etc/sqlite-server/env" ]; then
  install -m 0640 "$src/env.example" "$ROOT/etc/sqlite-server/env"
  if $real; then
    chown root:sqlite-server /etc/sqlite-server/env
  fi
  echo "created /etc/sqlite-server/env: set SQLITE_SERVER_ADMIN_TOKEN and the backup URL"
fi

install -m 0644 "$src/sqlite-server.service" "$ROOT/etc/systemd/system/sqlite-server.service"

if $real && ! command -v caddy >/dev/null 2>&1; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update
  apt-get install -y debian-keyring debian-archive-keyring apt-transport-https curl gpg
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' |
    gpg --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' \
    >/etc/apt/sources.list.d/caddy-stable.list
  apt-get update
  apt-get install -y caddy
fi

if [ -n "$domain" ]; then
  sed "s|{\$DOMAIN}|$domain|g" "$src/Caddyfile" >"$ROOT/etc/caddy/Caddyfile"
elif [ -s "$ROOT/etc/caddy/Caddyfile" ] && ! grep -q 'root \* /usr/share/caddy' "$ROOT/etc/caddy/Caddyfile"; then
  echo "no --domain: keeping the existing /etc/caddy/Caddyfile"
else
  install -m 0644 "$src/Caddyfile" "$ROOT/etc/caddy/Caddyfile"
  echo "no --domain: set DOMAIN in Caddy's environment (see the README) or edit /etc/caddy/Caddyfile"
fi

# shellcheck disable=SC2086
{
  $SYSTEMCTL daemon-reload
  $SYSTEMCTL enable sqlite-server
  if [ -n "$domain" ]; then
    $SYSTEMCTL enable caddy
    $SYSTEMCTL restart caddy
  fi
}

echo "setup done; next: install.sh <tarball>"
