#!/usr/bin/env bash
# Release smoke test: builds the release, unpacks it, runs the server from the
# unpacked tree and exercises health, admin, pipeline, metrics, logs and
# shutdown. Needs curl, jq, tar and objdump (the release build checks glibc
# symbols). Validates the Caddyfile when caddy is installed.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

for tool in curl jq tar objdump; do
  command -v "$tool" >/dev/null || { echo "smoke: $tool is required" >&2; exit 1; }
done

case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64 | arm64) arch=arm64 ;;
  *) echo "smoke: unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac

work="$(mktemp -d "${TMPDIR:-/tmp}/turso-smoke.XXXXXX")"
pid=
cleanup() {
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "smoke: FAIL: $*" >&2
  if [ -s "$work/server.log" ]; then
    echo "--- server log (tail) ---" >&2
    tail -n 30 "$work/server.log" >&2
  fi
  exit 1
}

free_port() {
  local p
  while :; do
    p=$((20000 + RANDOM % 12768))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
      echo "$p"
      return
    fi
  done
}

mkdir -p "$work/dist" "$work/unpack" "$work/data" "$work/tmp"

echo "smoke: building release"
ALLOW_DIRTY=1 DIST="$work/dist" ./scripts/release.sh >"$work/release.out" 2>&1 || { cat "$work/release.out" >&2; fail "release build failed"; }
tarball="$(ls "$work"/dist/sqlite-server-*-linux-"$arch".tar.gz)"
tar -xzf "$tarball" -C "$work/unpack"
bin="$(echo "$work"/unpack/sqlite-server-*/bin/sqlite-server)"
[ -x "$bin" ] || fail "no bin/sqlite-server in $tarball"

client_port="$(free_port)"
admin_port="$(free_port)"
while [ "$admin_port" = "$client_port" ]; do admin_port="$(free_port)"; done
client="127.0.0.1:$client_port"
admin="127.0.0.1:$admin_port"
admin_token="smoke-admin-token-0123456789abcdef0123456789"

"$bin" token-key --key-file "$work/token-key.pem" 2>"$work/token-key.out" || { cat "$work/token-key.out" >&2; fail "token-key failed"; }

"$bin" serve \
  --key-file "$work/token-key.pem" \
  --listen "$client" --admin-listen "$admin" \
  --data-dir "$work/data" --engine-temp-dir "$work/tmp" \
  --admin-token "$admin_token" --shutdown-timeout 30s \
  --log-format json >"$work/server.log" 2>&1 &
pid=$!

echo "smoke: waiting for /readyz"
ready=
for _ in $(seq 1 100); do
  kill -0 "$pid" 2>/dev/null || fail "server exited during startup"
  if [ "$(curl -s -o /dev/null -w '%{http_code}' "http://$client/readyz" || true)" = 200 ]; then
    ready=1
    break
  fi
  sleep 0.1
done
[ -n "$ready" ] || fail "/readyz did not return 200 within 10s"

admin_post() {
  curl -fsS -X POST "http://$admin$1" \
    -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' -d "$2"
}

admin_post /v1/databases '{"id":"smoke","tenant_id":"smoke"}' >/dev/null || fail "create database"
token="$(admin_post /v1/tokens '{"database_id":"smoke","access":"rw","expires_in_seconds":600}' | jq -er .token)" || fail "create token"

resp="$(curl -fsS -X POST "http://$client/db/smoke/v2/pipeline" \
  -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
  -d '{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1"}},{"type":"close"}]}')" || fail "pipeline request"
jq -e '.results[0].type == "ok"' >/dev/null <<<"$resp" || fail "pipeline response not ok: $resp"

count=
for _ in $(seq 1 10); do
  metrics="$(curl -fsS "http://$admin/metrics")" || fail "GET /metrics"
  count="$(grep -E '^sqlite_server_http_requests_total\{(class="pipeline",code="200"|code="200",class="pipeline")\} ' <<<"$metrics" | awk '{print $2}' | head -n 1 || true)"
  if [ -n "$count" ] && awk -v c="$count" 'BEGIN { exit !(c >= 1) }'; then break; fi
  count=
  sleep 0.1
done
if [ -z "$count" ]; then
  fail 'sqlite_server_http_requests_total{class="pipeline",code="200"} is missing or below 1'
fi

echo "smoke: sending SIGTERM"
kill -TERM "$pid"
saw503=
down=
ok200=
deadline=$((SECONDS + 40))
while kill -0 "$pid" 2>/dev/null; do
  [ "$SECONDS" -lt "$deadline" ] || fail "server did not exit within 40s of SIGTERM"
  code="$(curl -s -m 1 -o /dev/null -w '%{http_code}' "http://$client/readyz" || true)"
  [ "$code" = 503 ] && saw503=1
  # /readyz may still answer 200 until the shutdown handler runs; once it has
  # stopped answering 200 (503 or refused), a 200 is a failure.
  if [ "$code" != 200 ]; then down=1; elif [ -n "$down" ]; then ok200=1; fi
  sleep 0.05
done
rc=0
wait "$pid" || rc=$?
pid=
[ "$rc" = 0 ] || fail "server exited with status $rc"
[ -z "$ok200" ] || fail "/readyz returned 200 after SIGTERM"
echo "smoke: server exited 0 after SIGTERM (503 observed during drain: ${saw503:-no})"

[ -s "$work/server.log" ] || fail "server wrote no log lines"
bad="$(jq -R 'fromjson | select((.severity | type) != "string" or (.message | type) != "string")' <"$work/server.log")" ||
  fail "a log line is not valid JSON"
[ -z "$bad" ] || fail "a log line lacks severity or message: $bad"

if command -v caddy >/dev/null; then
  DOMAIN=example.com caddy validate --config deploy/linux/Caddyfile || fail "caddy validate"
else
  echo "smoke: caddy not installed, skipping caddy validate"
fi

echo "smoke: PASS"
