# sqlite-server

Server-side code, whether serverless functions that scale to zero or always-on servers, needs a database. This project is a Turso Cloud-style offering: customers create as many SQLite databases as they want, define their own schemas, connect with existing libSQL/Turso client SDKs over the Hrana HTTP protocol, and pay by usage. It is a Go server on top of SQLite (Turso, the Rust SQLite rewrite, is an alternative engine), running on infrastructure the operator controls, with near-zero cost per idle database.

See `docs/superpowers/specs/2026-12-14-sqlite-server-design.md` for the design.

## Quickstart

```sh
make build
bin/sqlite-server serve --admin-token "$(openssl rand -hex 24)" --data-dir ./data
```

Create a database and a token through the admin API (default `127.0.0.1:8081`):

```sh
export ADMIN_TOKEN=...   # the value passed to --admin-token
curl -X POST localhost:8081/v1/databases \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"id":"mydb","tenant_id":"me","max_size_bytes":1073741824}'
curl -X POST localhost:8081/v1/tokens \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"database_id":"mydb","access":"rw","expires_in_seconds":3600}'
```

Connect with `@libsql/client`. With path addressing, end the URL with a trailing
slash, because the client resolves protocol paths relative to it:

```js
import { createClient } from "@libsql/client";

const db = createClient({ url: "http://localhost:8080/db/mydb/", authToken: "<token>" });
await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)");
await db.execute({ sql: "INSERT INTO t (name) VALUES (?)", args: ["alice"] });
console.log((await db.execute("SELECT * FROM t")).rows);
```

With `--base-domain example.com`, databases are also addressed as `https://mydb.example.com`.

## Known limitations

- With `--engine turso`, a running statement cannot be cancelled. The Turso C
  ABI has no interrupt call, so a client deadline or disconnect is honored only
  between result rows; a single long step (for example `count(*)` over a large
  recursive CTE) runs to completion, `--statement-timeout` cannot stop it, and
  rows read/written are not metered. To bound the impact, each database admits
  at most `--max-concurrent-per-db` (default 8) client requests at once; a
  request that waits more than 5 seconds for a slot gets HTTP 503
  `{"error":"too many concurrent requests for this database"}`. The default
  `--engine sqlite` interrupts running statements.
- The `temp` schema is not available: `CREATE TEMP ...` and `temp.`-qualified
  names are rejected with `BLOCKED`, because TEMP storage is not bounded by the
  database size limit. This also rejects a table alias or CTE named `temp` used
  as a qualifier.

## Engine and statement timeout

The default engine is upstream SQLite 3.54.1 plus one patch: Cloudflare
workerd's `0001-row-counts-plain.patch` (commit `8cd68e7`), which adds rows
read and rows written counters. It is built as a shared library,
`libsqlite_server_sqlite3` (`.so`, `.dylib` on macOS), that the server loads at
runtime without cgo. `make engine` downloads the pinned source, checks its
sha256, applies the patch, builds with
`-O2 -DSQLITE_THREADSAFE=1 -DSQLITE_ENABLE_FTS5 -DSQLITE_ENABLE_MATH_FUNCTIONS`
and checks that the library links only system libraries. It needs `cc`,
`make`, `patch` and `curl`, and skips the build when the library in
`lib/<goos>_<goarch>/` is current.

- `--engine sqlite|turso` (default `sqlite`, env `SQLITE_SERVER_ENGINE`).
  `sqlite` supports interrupting statements and counts rows read and written.
  `turso` loads upstream Turso's `libturso_sqlite3` instead; build it with
  `ENGINE=turso make engine` (needs Rust; `TURSO_REF`, default `v0.8.4`, picks
  the tag).
- `--engine-lib PATH` (env `SQLITE_SERVER_ENGINE_LIB`): the engine library.
  Default: `libsqlite_server_sqlite3` (or `libturso_sqlite3` for `turso`) next
  to the executable. Startup fails if the library is missing, lacks a required
  symbol, or is the wrong kind (a stock SQLite library is refused).
- `--statement-timeout DURATION` (default `30s`, env
  `SQLITE_SERVER_STATEMENT_TIMEOUT`): a statement that runs longer is interrupted
  and fails with code `SQLITE_INTERRUPT` and message
  `statement timed out after 30s`. It applies to each execute, batch step,
  cursor step and to a whole sequence.

## Usage metering and quotas

With `--engine sqlite`, the server counts rows read and rows written per database
and samples each database's size on disk. Counts are per calendar month (UTC)
and reset when the month changes. A database is active in a month if it served
at least one successful `/v2/pipeline`, `/v3/pipeline` or `/v3/cursor` request.

- `--usage-flush-interval DURATION` (default `30s`, env
  `SQLITE_SERVER_USAGE_FLUSH_INTERVAL`): how often counters are written to the
  metadata store and the sink. A crash loses at most one interval.
- `--storage-sample-interval DURATION` (default `5m`, env
  `SQLITE_SERVER_STORAGE_SAMPLE_INTERVAL`): how often open databases are sized.
  Every database is also sized at startup, and when it closes.

Row counts come from the engine's per-statement counters, which are C `int`s:
a single statement's count saturates at 2^31-1 (2,147,483,647), so a statement
that reads or writes more rows than that is under-counted.

Quotas are set per database with `PATCH /v1/databases/{id}` and the fields
`rows_read_quota` and `rows_written_quota`. `0` means unlimited. A quota is
checked before each statement against the counted usage, so one statement can
overshoot it. Over `rows_written_quota`, statements that write fail with code
`QUOTA_EXCEEDED` and message `rows written quota exceeded for this month`;
reads keep working. Over `rows_read_quota`, every statement fails with
`QUOTA_EXCEEDED` except `COMMIT`, `END` and `ROLLBACK`.

Admin endpoints:

- `GET /v1/databases/{id}/usage`: usage for one database (`?month=YYYY-MM`).
- `GET /v1/usage`: usage for all databases (`?month=` and `?tenant_id=`). It
  flushes the counters first, so it also publishes to the sink.
- `POST /v1/databases/{id}/usage/reset`: reset the quota counters for the
  current month.

### Usage sink

`--usage-sink` (default `none`, env `SQLITE_SERVER_USAGE_SINK`) publishes a usage record per database on each
flush. The metadata store stays the source of truth; a slow or failing sink
never blocks client requests.

- `none`: no publishing.
- `stdout`: JSON lines on standard output.
- `file:<path>`: JSON lines appended to the file.
- `webhook:<url>`: `POST` with `Content-Type: application/json` and a JSON array
  of records as the body. With `--usage-webhook-token TOKEN` (env
  `SQLITE_SERVER_USAGE_WEBHOOK_TOKEN`) the request carries
  `Authorization: Bearer TOKEN`. Network errors and server errors (5xx) are
  retried a few times; client errors (4xx) are not retried. A batch that still
  fails is dropped.

Each record has `database_id`, `tenant_id`, `month`, `rows_read_delta` and
`rows_written_delta` (since the previous flush), `rows_read` and `rows_written`
(month totals), `active`, `storage_bytes` and `time`.

With `--engine turso`, rows read and rows written are not counted, so row quotas
are never reached. Storage sampling and the active flag still work.

## Development

Tests need the engine library: run `make engine` first (`make test` and `make e2e` do it for you). It needs a C compiler, `make`, `patch` and `curl`. `make build` copies the library next to `bin/sqlite-server`. `REQUIRE_ENGINE_LIB=1` makes a missing sqlite library fail tests instead of skipping them. To also test the Turso engine, run `ENGINE=turso make engine` (needs Rust) and set `REQUIRE_TURSO_LIB=1`.

## End-to-end tests

`go test -tags e2e ./test/e2e/` runs the Go client tests against the sqlite
engine and fails if its library is missing. `make e2e` also runs
`@libsql/client` and `@tursodatabase/serverless` in a `node:22` Docker container.

## Third-party notices

`third_party/sqlite-row-counts/` holds the vendored row-count patch for SQLite
(from Cloudflare workerd, Apache-2.0; the counter design comes from libSQL,
MIT) with its licenses and provenance. SQLite itself is in the public domain.
