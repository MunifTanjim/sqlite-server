#!/usr/bin/env bash
# Prints the third-party license notices for a release to stdout: SQLite, the
# vendored row-count patch, and one section per non-std Go module that
# ./cmd/sqlite-server depends on. Exits non-zero naming any module without a
# license file.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

export CGO_ENABLED=0
main_module="$(go list -m)"
modcache="$(go env GOMODCACHE)"

section() {
  printf '\n================================================================================\n%s\n================================================================================\n\n' "$1"
}

echo "Third-party notices for sqlite-server"

section "SQLite"
cat <<'BLESSING'
The author disclaims copyright to the SQLite source code. In place of
a legal notice, here is a blessing:

   * May you do good and not evil.
   * May you find forgiveness for yourself and forgive others.
   * May you share freely, never taking more than you give.
BLESSING

section "SQLite row-count patch (Cloudflare workerd, Apache-2.0)"
cat third_party/sqlite-row-counts/LICENSE

section "SQLite row-count patch, counter design (libSQL, MIT)"
cat third_party/sqlite-row-counts/LICENSE-libsql

mods="$(go list -deps -f '{{with .Module}}{{.Path}}|{{.Dir}}|{{.Version}}{{end}}' ./cmd/sqlite-server | sort -u)"
mods="$(grep . <<<"$mods" | grep -v "^$main_module|" || true)"
if [ -z "$mods" ]; then
  echo "third-party-licenses: go list found no third-party modules" >&2
  exit 1
fi

missing=()
while IFS='|' read -r path dir version; do
  files=()
  if [ -n "$dir" ] && [ -d "$dir" ]; then
    found="$(find "$dir" -maxdepth 1 -type f \( -iname 'LICENSE*' -o -iname 'COPYING*' \) | sort)"
    while IFS= read -r f; do [ -n "$f" ] && files+=("$f"); done <<<"$found"
  fi
  if [ ${#files[@]} -eq 0 ]; then
    missing+=("$path@$version (looked in ${dir:-$modcache})")
    continue
  fi
  section "$path $version"
  for f in "${files[@]}"; do
    cat "$f"
    echo
  done
done <<<"$mods"

if [ ${#missing[@]} -gt 0 ]; then
  echo "third-party-licenses: no LICENSE or COPYING file for:" >&2
  printf '  %s\n' "${missing[@]}" >&2
  exit 1
fi
