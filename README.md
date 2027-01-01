# sqlite-server

Server-side code, whether serverless functions that scale to zero or always-on servers, needs a database. This project is a Turso Cloud-style offering: customers create as many SQLite databases as they want, define their own schemas, connect with existing libSQL/Turso client SDKs over the Hrana HTTP protocol, and pay by usage. It is a Go server on top of SQLite (Turso, the Rust SQLite rewrite, is an alternative engine), running on infrastructure the operator controls, with near-zero cost per idle database.

See `docs/superpowers/specs/2026-12-14-sqlite-server-design.md` for the design.

## Quickstart

```sh
make build
mkdir -p data
bin/sqlite-server token-key --key-file ./data/token-key.pem
bin/sqlite-server serve --admin-token "$(openssl rand -hex 24)" --data-dir ./data
```

`serve` refuses to start without the token signing key (`--key-file`, default
`<data-dir>/token-key.pem`). Create it once with `token-key` and keep it in
your secret manager: it is not generated on startup and not in the backups,
and without it every client token must be reissued.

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

Tokens are per database: `database_id` is required. Tenant-scoped tokens
(`tenant_id`) are not supported and the admin API answers them with 400.

With backups on, token create and revoke are written to the backup bucket before
they return (see "Admin API").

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

## Logs and version

Logs go to stderr. `--log-format text` (default, env `SQLITE_SERVER_LOG_FORMAT`)
writes `slog` text lines. `--log-format json` writes one JSON object per line
with the keys `severity` (`DEBUG`, `INFO`, `WARNING` or `ERROR`), `message` and
`time`, plus the record's attributes. `recover` takes the same flag.

`sqlite-server version` prints `sqlite-server <version>`. The version is `dev`
unless set at build time with
`-ldflags "-X github.com/MunifTanjim/sqlite-server/internal/version.Version=<v>"`.
The `sqlite-server started` log line includes it.

## Health checks

The client listener serves two unauthenticated endpoints that return no tenant or database information:

- `GET` and `HEAD /healthz` return `200 ok` whenever the process is serving requests.
- `GET` and `HEAD /readyz` return `503 not ready` before the server starts serving and once shutdown begins. While it is serving they return `200` with a JSON body, `{"status":"ok"}` or `{"status":"degraded"}`. `degraded` means an open database refuses writes: its unshipped backup frames are at least `--max-unsynced` old, or its ownership is not yet confirmed in this process. The status code stays 200, so a load balancer keeps routing to the node; the check reads in-memory state only, with no meta query or bucket call.

`/readyz` reports 503 as soon as shutdown begins; there is no delay before the listener stops accepting, and load balancers are out of scope. Other methods return 405.

## Metrics

The admin listener serves Prometheus metrics at `GET /metrics`, without the admin token. Keep the admin listener on a private network. No metric is labelled per database or per tenant.

- `sqlite_server_http_requests_total{class,code}`: requests by class and status code. Classes are `pipeline`, `cursor`, `health`, `admin` and `other`. `GET /metrics` requests are not counted.
- `sqlite_server_http_request_duration_seconds{class}`: request duration histogram, buckets from 1 ms to 60 s.
- `sqlite_server_databases_open`: databases open or opening.
- `sqlite_server_database_opens_total`, `sqlite_server_database_closes_total`: databases opened and closed (idle, evicted, removed or at shutdown).
- `sqlite_server_database_evictions_total`: databases closed to stay within `--max-open`.
- `sqlite_server_connections_idle`: pooled idle connections across open databases.
- `sqlite_server_connections_opened_total`: engine connections opened for client requests (pooled reuse is not counted).
- `sqlite_server_write_wait_seconds`: time statements waited for a database's write queue, histogram, buckets from 1 ms to 10 s. Only waits are observed, including those that timed out.
- `sqlite_server_write_wait_timeouts_total`: waits for the write queue that hit the busy timeout (`SQLITE_BUSY`).
- `sqlite_server_concurrency_rejections_total{scope}`: requests rejected with HTTP 503 by `--max-concurrent-per-db` (`scope="database"`) or `--max-concurrent-per-tenant` (`scope="tenant"`).
- `sqlite_server_quota_rejections_total{kind}`: statements rejected with `QUOTA_EXCEEDED` by the rows read (`kind="read"`) or rows written (`kind="write"`) quota.
- `sqlite_server_auth_failures_total{reason}`: client requests rejected for their token: `invalid` (missing, malformed, unknown or untrusted), `expired`, `revoked`, or `forbidden` (a valid token for another database, answered with 404).
- `sqlite_server_usage_flushes_total`, `sqlite_server_usage_flush_failures_total`: usage flushes, and those whose commit to the metadata store failed.
- `sqlite_server_usage_publish_failures_total`: usage publishes to the sink that failed.
- The standard Go runtime (`go_*`) and process (`process_*`) metrics.

With backups enabled:

- `sqlite_server_backup_syncs_total`, `sqlite_server_backup_sync_failures_total`: backup syncs, including final syncs at close, and those that failed.
- `sqlite_server_backup_sync_duration_seconds`: backup sync duration histogram, buckets from 10 ms to 30 s.

  Both include the idle syncs that find nothing to ship: each open database syncs every `--backup-sync-interval`.
- `sqlite_server_backup_states_queued`: backup-state saves waiting for the metadata writer.
- `sqlite_server_backup_manifests_pending`: manifests the last sweep (every minute) left pending.
- `sqlite_server_meta_backup_last_success_timestamp_seconds`: Unix time of the last meta database upload; 0 before the first.
- `sqlite_server_backup_snapshot_failures_total`: periodic level-9 snapshot uploads that failed.
- `sqlite_server_oldest_unsynced_write_age_seconds`: the largest age of unshipped WAL frames over open databases, computed at scrape time.
- `sqlite_server_writes_refused_backup_total`: statements refused with `BACKUP_UNAVAILABLE` because the backup lagged beyond `--max-unsynced`.
- `sqlite_server_offloads_total`, `sqlite_server_offload_failures_total`: databases offloaded, and offloads that started and failed.
- `sqlite_server_cold_starts_total`, `sqlite_server_cold_start_failures_total`: offloaded databases restored on a request, and restores that ran and failed.
- `sqlite_server_cold_start_refusals_total`: cold starts refused because the database was busy or deleted; not failures.
- `sqlite_server_cold_start_duration_seconds`: histogram of successful cold starts, from the start of the restore to the database being marked active; buckets from 50 ms to 30 s.
- `sqlite_server_databases_owned`, `sqlite_server_databases_offloaded`: live databases this node owns (active or offloaded) and live databases offloaded, read from the metadata store and cached for up to 10 s.

## Known limitations

- Each database admits at most `--max-concurrent-per-db` (default 8) client
  requests at once; a request that waits more than 5 seconds for a slot gets
  HTTP 503 `{"error":"too many concurrent requests for this database"}`.
- Each tenant admits at most `--max-concurrent-per-tenant` (default 64, env
  `SQLITE_SERVER_MAX_CONCURRENT_PER_TENANT`) client requests at once across
  its databases; a request that cannot get a tenant slot within the same
  5-second wait gets HTTP 503
  `{"error":"too many concurrent requests for this tenant"}`.
- Each tenant can hold at most `--max-streams-per-tenant` (default 1000, env
  `SQLITE_SERVER_MAX_STREAMS_PER_TENANT`) open streams across its databases,
  alongside `--max-streams-per-db` (128) and `--max-streams` (10000); a
  request that would open one more gets HTTP 503
  `{"error":"too many open streams"}`. A database with no tenant id counts
  as its own tenant for both limits.
- The `temp` schema is not available: `CREATE TEMP ...` and `temp.`-qualified
  names are rejected with `BLOCKED`, because TEMP storage is not bounded by the
  database size limit. This also rejects a table alias or CTE named `temp` used
  as a qualifier.
- The SQL policy that rejects statements with `BLOCKED` reads the SQL text
  itself. On the sqlite engine it is backed by an SQLite authorizer that
  denies, as each client statement is prepared, `ATTACH`, `DETACH`, TEMP
  objects, `load_extension` and pragmas or `pragma_*` functions outside the
  policy's allowlist, so SQL the policy misreads still gets `BLOCKED`.
- FTS5 maintenance commands (`INSERT INTO ft(ft) VALUES('rebuild')`,
  `'merge'`, `'optimize'`, `'integrity-check'`, `'delete-all'`, `'rank'` and
  the rest) are refused with `BLOCKED` "FTS5 commands are not allowed",
  because one counted row can rewrite many pages. An insert whose column
  list names the table itself is refused when the table is an FTS5 table or
  does not exist yet, including inside a trigger body; on a regular table
  with a column of its own name it runs normally. `CREATE VIRTUAL TABLE` and
  `ALTER TABLE ... RENAME TO` are refused when a stored trigger inserts into
  the new name in that form. Ordinary FTS5 inserts and `MATCH` queries work.
- `total_changes()` includes changes made by earlier streams on the same
  database; it does not cross databases.
- `PRAGMA integrity_check` and `quick_check` page reads are not counted as
  rows read.

## Engine and statement timeout

Databases run in WAL mode. The sqlite engine (the default) uses
`synchronous=NORMAL`; the turso engine profile keeps `synchronous=FULL`. A
crash of the server process loses no acknowledged write. With
`synchronous=NORMAL`, a power cut or OS crash can lose the most recent commits
but does not corrupt the database. Backups lag by about the sync interval
(1 s).

The default engine is upstream SQLite 3.54.1 plus one patch: Cloudflare
workerd's `0001-row-counts-plain.patch` (commit `8cd68e7`), which adds rows
read and rows written counters, with a local change to keep them in 64 bits.
It is built as a shared library,
`libsqlite_server_sqlite3` (`.so`, `.dylib` on macOS), that the server loads at
runtime without cgo. `make engine` downloads the pinned source, checks its
sha256, applies the patch, builds with
`-O2 -DSQLITE_THREADSAFE=1 -DSQLITE_ENABLE_FTS5 -DSQLITE_ENABLE_MATH_FUNCTIONS`
and checks that the library links only system libraries. It needs `cc`,
`make`, `patch`, `curl`, `tar` and `readelf` (Linux) or `otool` (macOS), and skips the build when the library in
`lib/<goos>_<goarch>/` is current.

- `--engine sqlite|turso` (default `sqlite`, env `SQLITE_SERVER_ENGINE`).
  Both engines interrupt statements and count rows read and written.
  The `turso` profile is incomplete and not supported for production: it
  lacks backups and several protections (see "Engine profile differences").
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
- `--request-timeout DURATION` (default `60s`, env
  `SQLITE_SERVER_REQUEST_TIMEOUT`): the time all statements of one pipeline or
  cursor request may take together. When it passes, the running statement is
  interrupted and it and every later execute, batch step, sequence, describe
  and cursor step fail with code `SQLITE_INTERRUPT` and message
  `request timed out after 60s`, without running. The exception is a plain
  `ROLLBACK` (`ROLLBACK [TRANSACTION [name]]`, not `ROLLBACK TO`) sent as an
  execute, batch step or cursor step: it still runs, free of the deadline,
  so the client can end its transaction; inside a sequence it fails like the
  rest. `close`, `store_sql`, `close_sql` and `get_autocommit` still run, so
  a pipeline ending in `close` still closes its stream. A cursor ends with
  that `step_error`. A statement that hits `--statement-timeout` first keeps
  that message.
- `--max-value-bytes BYTES` (default `33554432`, env
  `SQLITE_SERVER_MAX_VALUE_BYTES`): the largest string or blob value a
  statement can store or compute. With the default, a value over 32 MiB fails
  with code `SQLITE_TOOBIG`. SQL text is capped at `--max-request-bytes` in the
  same way.
- `--engine-heap-limit BYTES` (default `0`, off; env
  `SQLITE_SERVER_ENGINE_HEAP_LIMIT`): a hard limit on the memory the engine
  library allocates, across all databases. An allocation over it fails, and
  so does the statement that made it, usually with code `SQLITE_NOMEM`.
- `--engine-temp-dir DIR` (default empty, the system default; env
  `SQLITE_SERVER_ENGINE_TEMP_DIR`): where the engine puts its temporary files.
  Sorts, `DISTINCT`, `GROUP BY`, materialized CTEs and `CREATE INDEX` spill to
  them, and they are not bounded by the database size limit. Point this at its
  own size-capped volume (the deploy default is 10 GiB at
  `/var/lib/sqlite-server-tmp`). When it is full, statements that need temp
  space fail with `SQLITE_FULL` until space is freed. The directory must exist
  and be writable at startup. With `--engine turso` it is applied through
  `TMPDIR`, which also redirects the process's other temporary files.
- `--max-wal-factor N` (default `4`, env `SQLITE_SERVER_MAX_WAL_FACTOR`) and
  `--min-wal-cap BYTES` (default `268435456`, env `SQLITE_SERVER_MIN_WAL_CAP`):
  a write is refused with `SQLITE_FULL` while a database's WAL file is larger
  than `N` times the larger of its size limit and its data file, and at least
  `--min-wal-cap`. Reads, and writes in a transaction that already holds the
  write lock, are not affected. A refused writer checkpoints the WAL itself,
  or with backups on, the backup replicator truncates it on its next sync.
  Writes resume once that succeeds; a long-running read transaction can
  delay it.
- `--max-db-size BYTES` (default `1073741824`, env
  `SQLITE_SERVER_MAX_DB_SIZE`): the largest `max_size_bytes` a database can
  have. `POST /v1/databases` and `PATCH /v1/databases/{id}` reject a larger
  value with `400`. A database created without `max_size_bytes` gets the
  smaller of 1 GiB and this cap. Databases that already exceed it keep their
  stored limit until updated. It also bounds cold start time (see
  [Size cap](#size-cap)).
- `--max-txn-age DURATION` (default `30s`, env `SQLITE_SERVER_MAX_TXN_AGE`):
  a transaction left open across requests is rolled back this long after the
  first request that left it open ended (checked while no request is using
  the stream), and the next request on its stream gets `stream not found`. A
  transaction inside one request is bounded by `--request-timeout` instead.
- `--max-stream-age DURATION` (default `1h`, env
  `SQLITE_SERVER_MAX_STREAM_AGE`): a stream older than this is closed (any
  open transaction rolled back) when it is next idle between requests, even
  if it is in regular use; the next request on it gets `stream not found`.
- `--max-stored-sql-per-stream N` (default `1000`, env
  `SQLITE_SERVER_MAX_STORED_SQL_PER_STREAM`): the most statements a stream can
  hold with `store_sql`. Beyond it `store_sql` fails with `PROTOCOL_ERROR`
  until a `close_sql` frees a slot.
- `--max-stored-sql-bytes-per-stream BYTES` (default `4194304`, env
  `SQLITE_SERVER_MAX_STORED_SQL_BYTES_PER_STREAM`): the most total SQL text a
  stream can hold with `store_sql`. Beyond it `store_sql` fails with
  `PROTOCOL_ERROR` until a `close_sql` frees space.
- `--max-stored-sql-bytes-per-tenant BYTES` (default `268435456`, env
  `SQLITE_SERVER_MAX_STORED_SQL_BYTES_PER_TENANT`): the most total SQL text all
  streams of one tenant can hold with `store_sql` (a database with no tenant
  id counts as its own tenant).
- `--max-stored-sql-bytes BYTES` (default `1073741824`, env
  `SQLITE_SERVER_MAX_STORED_SQL_BYTES`): the most total SQL text all streams on
  the server can hold with `store_sql`. Beyond either budget `store_sql` fails
  with `PROTOCOL_ERROR` and a message naming the budget, until a `close_sql`
  or a closed or expired stream frees space.
- `--shutdown-timeout DURATION` (default `30s`, env
  `SQLITE_SERVER_SHUTDOWN_TIMEOUT`): the time allowed to drain requests, close
  databases and flush usage and metadata. The orchestrator's stop grace period
  (Docker `--stop-timeout`, Kubernetes `terminationGracePeriodSeconds`) must
  exceed it by the post-drain work (about 19 seconds, plus up to 5 seconds per
  batch of 32 open databases closed), or the process is killed mid-shutdown.
  Under systemd this is `TimeoutStopSec` (60s in the shipped unit).
- `--idle-timeout DURATION` (default `1m`, env `SQLITE_SERVER_IDLE_TIMEOUT`):
  how long a database with no activity stays open before it is closed. Closing
  frees its memory and file descriptors; the next request reopens it.

## Engine profile differences

The turso profile is incomplete. These protections apply only to the sqlite engine. With `--engine turso`:

- There is no value or SQL length limit: `--max-value-bytes` is ignored and
  SQL text is not capped at `--max-request-bytes` by the engine.
- There is no heap backstop: `--engine-heap-limit` is ignored, with a warning
  at startup.
- Rows read and written saturate at 2^31-1 per statement, so larger
  statements are under-counted.
- Quotas are checked only before each statement, so one statement can
  overshoot a quota without bound.
- There is no authorizer behind the SQL policy: a statement the policy
  misreads reaches the engine unchecked.
- The turso library spills sorts and `DISTINCT` to a `tursodb_temp_file` on
  disk and ignores `SQLITE_TMPDIR`, so `--engine-temp-dir` is applied to it
  through `TMPDIR`, which also redirects other temporary files of the process.
- A write that fails inside a transaction keeps the write gate until the
  transaction ends, so other writers wait until then; `--max-txn-age` bounds
  how long a transaction left open across requests can hold it.
- FTS5 is not available (the library has no `fts5` module), so the FTS5
  checks above only matter on the sqlite engine.

## Usage metering and quotas

With either engine, the server counts rows read and rows written per database
and samples each database's size on disk (the data file plus its WAL). Counts are per calendar month (UTC)
and reset when the month changes. A database is active in a month if it served
at least one successful `/v2/pipeline`, `/v3/pipeline` or `/v3/cursor` request.

- `--usage-flush-interval DURATION` (default `30s`, env
  `SQLITE_SERVER_USAGE_FLUSH_INTERVAL`): how often counters are written to the
  metadata store and the sink. A crash loses at most one interval.
- `--storage-sample-interval DURATION` (default `5m`, env
  `SQLITE_SERVER_STORAGE_SAMPLE_INTERVAL`): how often open databases are sized.
  Every database is also sized at startup, and when it closes. Sizes taken on
  close are queued and written in one transaction every 5 seconds and at
  shutdown.

Row counts come from the engine's per-statement counters. On the sqlite
engine they are exact 64-bit counts. On the turso engine they are C `int`s: a
single statement's count saturates at 2^31-1 (2,147,483,647), so a statement
that reads or writes more rows than that is under-counted.

Quotas are set per database with `PATCH /v1/databases/{id}` and the fields
`rows_read_quota` and `rows_written_quota`. `0` means unlimited. A quota is
checked before each statement against the counted usage. On the sqlite engine
it is also checked every 100,000 VM instructions while a statement runs, and a
statement that goes past the rows left is stopped as a timed-out statement
is (its changes are undone; inside a transaction SQLite may roll back the
whole transaction) and fails with `QUOTA_EXCEEDED`. It can still overshoot by
the rows it counts between two checks. On the turso engine one statement can overshoot
without bound. Over `rows_written_quota`, statements that write fail with code
`QUOTA_EXCEEDED` and message `rows written quota exceeded for this month`;
reads keep working. Over `rows_read_quota`, every statement fails with
`QUOTA_EXCEEDED` except `COMMIT`, `END` and `ROLLBACK`.

Admin endpoints:

- `GET /v1/databases/{id}/usage`: usage for one database (`?month=YYYY-MM`).
- `GET /v1/usage`: usage for all databases (`?month=` and `?tenant_id=`). It
  flushes the counters first, so it also publishes to the sink.
- `POST /v1/databases/{id}/usage/reset`: reset the quota counters for the
  current month.

A database released to another node is left out of `GET /v1/usage`, and its
per-database usage endpoints answer `421` with code `database_not_on_node`,
so only the node that owns a database reports its usage.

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

Turso counts rows by different rules than SQLite and D1. In the design spec's
comparison, updating 10 rows of an indexed column counts 30 rows written on
Turso and 20 on patched SQLite, a primary-key lookup counts 0 rows read on Turso
and 1 on SQLite, and an index lookup counts 1 read on Turso and 2 on SQLite.
The SQLite counts match D1's published rules. Quotas and billing numbers
therefore differ between engines for the same workload.

## Backups and restore

Backups are off unless `--backup-url` is set. With the sqlite engine, the
server then ships every database's changes to a bucket continuously. With
`--engine turso` backups are disabled and the server logs a warning.


Flags (each also reads `SQLITE_SERVER_<FLAG>`, for example `SQLITE_SERVER_BACKUP_URL`):

- `--node-id`: names this node in the bucket (`nodes/<node-id>/meta.db` and
  the node marker `nodes/<node-id>/node.json`, see
  [Node marker](#node-marker)). Required with `--backup-url`; lowercase letters, digits and hyphens, at most
  63 characters, starting with a letter or digit. Keep it stable across
  restarts and use a different one on each node. The server holds an
  exclusive `flock` on `<data-dir>/.lock` while it runs, so a second server on
  the same data directory fails to start.
- `--backup-url`: bucket URL: `file://`, `s3://`, `gs://` or `azblob://`. Empty
  (the default) disables backups. The bucket must support conditional writes
  (see [Bucket requirements](#bucket-requirements)).
- `--backup-sync-interval` (default `1s`): how often new changes are uploaded.
- `--max-unsynced` (default `2s`): how long a database's changes may wait for
  an upload before its writes are refused (see below). It must be at least
  twice `--backup-sync-interval`, since a delayed upload shows only after two
  sync intervals.
- `--backup-snapshot-interval` (default `24h`): how often a full snapshot is taken.
- `--backup-retention` (default `168h`): how far back point-in-time restore
  reaches. It must be at least `--backup-snapshot-interval`.
- `--deleted-retention` (default `168h`): how long a deleted database and its
  backups are kept before they are purged.
- `--backup-upload-concurrency` (default `64`): the most backup uploads in
  flight at once. Lower it if memory is tight. Each in-flight upload buffers
  data in memory, up to a per-backend limit (see below).

The offload and cold-start flags (`--offload-after`, `--offload-concurrency`,
`--cold-start-timeout`, `--restore-download-concurrency`) are under
[Tiering](#tiering); `--max-db-size` is under "Engine and statement timeout".

### Bucket requirements

The bucket must support conditional writes: create-only puts (the object must
not exist) and version-matched puts (the object must still have the version
that was read). They are GCS generation match, S3 `If-None-Match` and
`If-Match` (S3-compatible stores must support both), and Azure ETag matching.
The server uses them for the ownership record, the backup files and the
manifests, so two nodes cannot overwrite each other's data. Bucket IAM is
unchanged: the identity needs to read, write, list and delete objects under
the URL.

`file://` is for tests and a single process only. Its create-only check is
per-process, and it emulates version-matched puts with a lock file next to the
object (`owner.json.lock`). Do not share a `file://` bucket between processes
or over a network file system.

### Node marker

On its first start with backups on, the server creates
`nodes/<node-id>/node.json` in the bucket, create-only: `{"node", "instance",
"started_at", "bucket"}`. It shows that the bucket is the one this node writes
to. `bucket` is a random id set when the marker is created and kept by every
later rewrite; the data directory records the id it last checked in
`<data-dir>/node-bucket`. On every start the server checks it:

- **The marker is missing and the meta database holds a database created
  with an ownership record** (generation 1 or more, in any state), **or the
  data directory has a `node-bucket`** (it verified a marker before): the server
  refuses to start with `bucket does not contain this node's marker: wrong
  bucket, region or credentials?`, and changes nothing. A mistyped bucket, a
  wrong S3 region, or credentials that cannot see the bucket would otherwise
  make every `owner.json` look absent. Check `--backup-url` and the
  credentials. If you moved the node to a new bucket on purpose, copy the
  whole old bucket into it first (`dbs/` and `nodes/`), marker included.
- **The data directory has a `node-bucket` and the marker's `bucket` is
  another id, or missing**: the
  server refuses to start with `bucket's node marker belongs to another
  deployment: wrong bucket or reused node id?`, and changes nothing (the
  marker is not rewritten). The bucket is not the one this data directory
  has written to, or another deployment uses the same `--node-id` in it (say
  staging and production both run `node-1`, and production is pointed at
  staging's bucket). Without this check every `owner.json` would look absent
  and every database would become a tombstone. Check `--backup-url`, the
  credentials and `--node-id`; node ids must be unique per bucket. To point a
  data directory at another bucket on purpose, copy the old bucket into it
  as above; only if you mean to use a bucket whose marker was written by
  another data directory, delete `<data-dir>/node-bucket` before the start.
  A `node-bucket` that is missing (a new data directory) is written from the
  marker, and a marker without `bucket` gets one at that start; a data
  directory never replaces the id it recorded. If `node-bucket` cannot be
  written, the check fails and is retried as when the bucket is unreachable
  (below).
  A bucket copied for another deployment (to seed staging from production,
  say) must not include `nodes/`, or that deployment must use other node
  ids: the copied marker carries the bucket id, and the check cannot tell the
  copy from the original. Only a move of a node to a new bucket keeps
  `nodes/`.
- The marker is missing, no database has an ownership record and there is
  no `node-bucket` (a new node, or the first start of a node whose databases
  are all from before ownership records): the server creates it.
- The marker exists: the server rewrites `instance` (a random id per process
  start) and `started_at` with a version-matched write, and records the
  instance in `<data-dir>/node-instance`. If the stored instance is not the
  one this data directory last wrote, and its `started_at` is less than 24
  hours old, the server logs `another process may be running with the same
  node id`: two hosts may share a `--node-id` (a cloned VM image or env
  file). This is detection only; nothing is refused. Stop the duplicate and
  give each node its own id.
- The marker cannot be read (the bucket is unreachable): the server starts,
  logs a warning and checks again about every 2 seconds. Until a check
  passes, no ownership check passes: every database stays fenced (it opens
  for reads, writes pause after `--max-unsynced`), nothing of it is written
  to the bucket, creates, releases and adopts answer `503`, and a missing `owner.json` is never taken to mean that a database is
  gone (see [Ownership check](#ownership-check)). A later check that finds
  another deployment's marker (above) logs an error and stops checking: the
  server keeps running in that state until it is restarted on the right
  bucket.

`recover` keeps the old node's marker as it is (the replacement rewrites
`instance` on its first start) and refuses to run when the bucket has no
marker for the node but the rebuilt meta database would hold databases with
ownership records.

### Writes paused when backups lag

When a database's uploads fall behind (the bucket is unreachable or slow), its
writes are paused once its oldest unuploaded change is `--max-unsynced` old
(default `2s`; it must be at least twice `--backup-sync-interval`), so a node
lost during an outage loses roughly that window of changes at most. While
writes are paused, a statement that writes fails with the in-band Hrana error
code `BACKUP_UNAVAILABLE` and message `writes are paused until backups resume;
retry`, without running. The error is retryable. Reads keep working, and
`/readyz` keeps returning 200 with `{"status":"degraded"}` (see "Health
checks"). Writes resume on their own once an upload catches up. Each
database backs off between failed uploads (up to a minute), but while any
upload is failing the server reads its node marker about every 2 seconds,
and as soon as the bucket answers it retries every failed upload at once, so
writes resume within a few seconds of the bucket coming back.
Each upload pass and each hourly compaction and retention pass is cut off
after 10 times `--backup-sync-interval` or 30 seconds, whichever is longer
(for an upload pass, at least the time a full snapshot of the database takes
at 8 MiB/s, since a pass that starts a new chain uploads one), so a bucket call that hangs (a connection that stops answering without a
reset) fails into the same retry path instead of pausing writes for good.

- `COMMIT` or `END` inside a transaction rolls the transaction back and fails
  with the same error, so nothing commits while paused; this also applies to a
  transaction that only read, except on a read-only token. `RELEASE` inside a
  transaction fails with the same error without running and leaves the
  transaction open. `ROLLBACK` keeps working.
- The check runs before each statement, and again at `COMMIT` or `END` of a
  transaction, but not again at the end of an autocommit write statement (one
  outside `BEGIN`…`COMMIT`). Such a statement that starts before the limit is
  reached and keeps running while uploads fail can still commit and be
  acknowledged. In that overlap, what a forced takeover can lose grows from
  about `--max-unsynced` to the statement's duration, at most
  `--statement-timeout` (default `30s`). Run long writes inside a transaction
  if that matters: the `COMMIT` is checked.
- With both a write quota block and paused backups, writes fail with
  `BACKUP_UNAVAILABLE`.
- Writes are also refused, at once, for a database whose ownership has not
  been confirmed since this process started, for example because the bucket
  was unreachable when it was first opened (see
  [Ownership check](#ownership-check)).
- If a database's replicator stops unexpectedly (it logs `backup: replicator
  panicked`), its writes are paused the same way until the database is closed
  and reopened.
- The age is counted from the start of the last upload that left nothing
  pending, so it errs high. While an upload is overdue, the server checks the
  WAL file for new changes at most every 100 ms, so it can notice a new change
  up to 100 ms late.
- A periodic snapshot uploads in the background while changes keep uploading,
  so it does not pause writes, and no checkpoint runs until it ends. The
  snapshot that starts a new backup chain (first open, after a restore, or when
  the WAL cannot be continued) is not restorable until it lands, so writes made
  during it count as not uploaded and pause if it takes longer than
  `--max-unsynced`.

### Upload memory and file descriptors

Upload memory depends on the object size and the bucket backend (gocloud.dev
v0.50.0 defaults):

- Small WAL uploads hold about their own size.
- Large snapshot and compaction uploads hold up to: S3, about 64 MiB (a 16 MiB
  first part plus 6 buffers of 8 MiB; objects under 16 MiB are held whole);
  GCS, 16 MiB; Azure, 40 MiB (5 buffers of 8 MiB).

The worst case with the default of 64 concurrent uploads is about 4 GiB on S3,
1 GiB on GCS and 2.5 GiB on Azure. It is reached only when that many large
uploads run at once; with typical WAL uploads it is far lower.

With backups on, each open database uses about 8 file descriptors (data, WAL
and the shm mapping across 3 engine connections, plus clients). The hard
`nofile` limit must be at least about 8 times the number of databases open at
once (the cap is `--max-open`, so up to about 8 times that value). Go raises
the soft limit to the hard limit at startup.

### Layout

Each database is backed up under `dbs/<id>/` in the bucket, in the LTX format
that Litestream v0.5 uses:

- `dbs/<id>/ltx/0/`: one file per sync.
- `dbs/<id>/ltx/1/`: hourly compactions. They only make restores faster.
- `dbs/<id>/ltx/9/`: full snapshots.
- `dbs/<id>/manifest.json`: tenant, limits, creation and deletion time, and
  `tokens`: every token of the database (`jti`, `access`, `created_at`,
  `expires_at`, `revoked_at`), revoked and expired ones included. For an
  offloaded database it also has `offload_txid` and `offload_checksum` (see
  [Offload](#offload)); the manifest a release writes has the point it was
  released at in the same fields, and `usage`: every usage row of the database
  (see [Release](#release)).
- `dbs/<id>/owner.json`: the ownership record, `{"node", "generation",
  "state"}` (see [Ownership](#ownership)). Deleting a database keeps it;
  purging removes it with the rest of `dbs/<id>/`, which frees the id.

Level-0 files and the snapshot that starts a new chain are uploaded only if
their key is not already in the bucket, so a file written by another node is
never overwritten. When a level-0 key is taken, the server starts a new chain;
when a new chain's snapshot key is taken, it retries once above the highest
stored file.

The node marker is at `nodes/<node-id>/node.json` (see
[Node marker](#node-marker)).

The meta database is uploaded to `nodes/<node-id>/meta.db` (it was `meta/meta.db`
before multi-node support) about once a minute when it changed, and once more
at shutdown.

The `dbs/<id>` layout is unchanged, so Litestream can restore a database
straight from the bucket:

```sh
litestream restore -o out <url>/dbs/<id>
```

### Status

`GET /v1/databases/{id}/backup` returns `enabled`, `replicating`, `chain`,
`txid`, `last_sync_at`, `last_snapshot_at`, `last_error` and `last_error_at`.
With backups disabled it returns `{"enabled": false}`.

### Restore

`POST /v1/databases/{id}/restore` replaces the database with its backup. Open
streams are closed and requests get HTTP 503 until it finishes. With no body it
restores the latest state. With `{"timestamp": "<RFC 3339>"}` it restores the
state as of that time. The time must not be in the future or older than
`--backup-retention`. The response has `txid` and `restored_to`.

Point-in-time granularity is one second: the restore uses the last sync at or
before the timestamp, and the server syncs every `--backup-sync-interval`
(1 s by default). A restore starts a new backup chain with a fresh snapshot,
uploaded before the response, so the restored state is the latest backup as
soon as the restore returns. Earlier states stay reachable by timestamp.
An offloaded database can be restored the same way; it then becomes active
again.

### Undelete and purge

`DELETE /v1/databases/{id}` marks a database deleted. Until
`--deleted-retention` has passed, `POST /v1/databases/{id}/undelete` brings it
back. Hourly, the server purges databases deleted longer ago than that: it
removes their files and backups, and the id cannot be reused. A purge
deletes `owner.json` last, and only while it still names this node; until
then another node's create of the id gets `409`. Deleting a database this
node released answers `421` and changes nothing, even when the release lands
while the delete runs.

### Recovering a node

If a node and its disk are lost, rebuild its meta database on a replacement
host from the bucket:

```sh
sqlite-server recover --node-id ID --backup-url URL --data-dir DIR [--deleted-retention 168h]
```

**Run it only after the old node's VM is confirmed terminated** (powered off
through your cloud API), the same rule as a forced adopt. A node that is still
running can keep writing backups of its databases, and a later restore can
then be corrupt. `--node-id` (required) is the id of the lost node, and the
replacement serves under that id.

It refuses to run if `DIR/meta.db` exists, and takes the data directory lock
while it runs, so it cannot run beside a server on the same directory. It
also refuses, leaving no `meta.db`, if the bucket has no node marker for
`ID` (`nodes/ID/node.json`) but the rebuilt meta database would hold
databases created with ownership records: the server would refuse to start
on it (see [Node marker](#node-marker)). It keeps the old node's marker; the
replacement rewrites its instance on its first start. It
restores lazily: it downloads `nodes/ID/meta.db`, reads the ownership record of
every database in the bucket and the manifests of the databases the record
gives to `ID`, and marks those databases offloaded. It downloads no database
files and writes nothing to the bucket. `recover` takes no `--engine-lib`
(older versions did; passing it is an error). It takes `--log-format` like
`serve`.

- A database whose record names `ID` as owner is marked offloaded; the first
  request restores it (a cold start). Its row takes the record's generation,
  newer limits and deleted state from its manifest, and the manifest's tokens
  and revocations (token changes reach the manifest before they are
  acknowledged). It keeps its usage rows from the meta backup. A database
  from before ownership records (no record, generation 0) is also offloaded;
  the server creates its record on first open.
- A database the meta backup lacks whose record names `ID` (created or
  adopted after the last meta upload) is added from its manifest, with its
  tokens and, if the manifest is a release manifest, its usage. Otherwise it
  has no usage rows, and recover logs a warning naming it. The same applies
  to a database the meta backup holds as released whose record names `ID` as
  owner at a later generation (released, then adopted back after the last
  meta upload): its tombstone is replaced. A manifest deleted outside
  `--deleted-retention` is not added.
- A row whose record names another node or says released becomes a released
  tombstone (requests get 421). So does a row of a database created with a
  record whose record and manifest are both gone (purged by its owner). A row
  whose record is gone but whose manifest is not is offloaded like the
  node's databases; its cold start waits until its ownership can be checked.
  Other rows already released stay as they are.
- A database created before create stored a first snapshot and never opened
  has no backup: it is offloaded like the others, and its requests get `503`
  `database has no backup` (see [Cold start](#cold-start)).
- Purged databases, databases deleted outside `--deleted-retention`,
  databases whose purge had started, and databases whose record names `ID`
  but that have no manifest are skipped. Since create stores the manifest
  before it returns `201`, a record without a manifest is a create that never
  returned `201`, or a database created before that.

It prints the offloaded, added, released and skipped ids and exits 0, or exits
1 on error, leaving no `meta.db`. Start `serve` on the directory afterwards,
with the same token signing key as before so existing tokens stay valid (the
key is not in the backups). Cold starts of recovered databases are checked
against the LTX checksums only, not an offload point, since the old node may
have shipped writes after its last meta upload. Anything written after the
last upload is lost, at most about one second per database and about one
minute of usage counts.

## Multi-node

Several servers can share one bucket, each with its own `--node-id`, data
directory and meta database. A database is on one node at a time, as
`owner.json` says. The server does no routing: a parent service decides where
databases live and moves them with the admin API (`release`, `adopt`; see
"Admin API"). Requirements:

- Backups on (`--backup-url`) and a different `--node-id` on every node.
- The same token signing key on every node, so a token issued on one node works
  on the node that adopts the database.
- A bucket with conditional writes (see
  [Bucket requirements](#bucket-requirements)).

A client request for a database that was released to another node gets HTTP
`421` with `{"error": "database is not on this node", "code":
"database_not_on_node"}`, so the router can look up the database's node and
retry there. An id the node never held gets `404`.

**Moving a database: release it on the old node, then adopt it on the new
one. If the old node cannot release it (it is down), a forced adopt takes it
over, and the old VM must be confirmed terminated first** (see
[Adopt](#adopt)).

### Ownership

`dbs/<id>/owner.json` is the ownership record of a database: `{"node",
"generation", "state"}` with state `owned` or `released`. It is written with
conditional writes, so at most one node owns an id at a time, and ids are
unique across all nodes sharing the bucket. Ownership moves with release and
adopt (below); each adopt raises the generation by one.

With backups on, `POST /v1/databases` does the following before it returns
`201`:

1. Creates `owner.json`, owned by `--node-id` at generation 1, only if it is
   absent. If another node already holds the id, the create fails with `409`
   `database id already exists on another node`. If this node holds it, `409`
   `database already exists`.
2. Inserts the row and stores the first backup of the empty database while the
   id is held exclusively, so no request opens it in between: its local file
   and a level-9 snapshot at TXID 1, uploaded create-only, with the backup
   state recorded as a clean stop there, so the first open continues that chain
   without another snapshot. Every database therefore has a restorable backup
   from birth.
3. Writes the manifest.

A `201` means the record, the snapshot and the manifest are all in the bucket.
If the snapshot or the manifest fails, the create returns `503` `could not back
up the new database` and removes the local file, the row, any stored files and
the manifest and, last, the record, so the id can be created again. If the
record itself cannot be written (for example, the bucket is down), nothing has
been created and the create returns `503` `could not create the ownership
record; retry` with `Retry-After`; retry it. Until the node marker is
verified in this process (see [Node marker](#node-marker)), the create writes
nothing and returns `503` `the bucket's node marker is not verified yet;
retry` with `Retry-After`. Databases
created before ownership records existed have no record until their first open
(see [Ownership check](#ownership-check)).

### Ownership check

Every database that is not purged is fenced at startup: nothing of it is
uploaded or deleted in the bucket until its ownership is checked. The first
open of each database after a start (a client request, an offload, a cold
start, a restore, a purge or a manifest write) reads its `owner.json` once:

- `owner.json` names this node at the generation the meta database holds:
  the fence is lifted.
- It names another node or a later generation, or says `released`: the
  database becomes a released tombstone, its local files are deleted, and
  requests get `421`. This covers a node started again with its old disk
  after its databases were adopted elsewhere: it never uploads them.
- It is missing although the database was created with one, the bucket
  answered that the object does not exist (not a permission, missing-bucket
  or wrong-region error, which count as unreadable, below), the node marker
  was read in this process (see [Node marker](#node-marker)), and the
  database's `manifest.json` is missing too, as a purge by the node that
  owned it leaves them: the database becomes a released tombstone and
  requests get `421`, but its local directory `dbs/<id>/` is kept for an
  operator, at every later start too. If a later start finds `owner.json`
  naming this node again at the same generation, still owned (the node had
  been pointed at the wrong bucket and is back on the right one), the
  database is put back as it was: active with its local files, or offloaded
  (at the offload point of its `manifest.json`) if it had none, and the
  ownership check runs again before anything of it is uploaded. A database
  whose release had already marked it released here is put back as
  released, never local: retry the release to finish it. Otherwise check what happened, then remove the directory by hand.
  If any of those conditions does not hold, the record counts as unreadable
  (below).
- It is missing and the database is from before ownership records: it is
  created, owned by this node at generation 1.
- It is missing and the database's purge had started: the purge deleted
  `owner.json` last, so the bucket part is done. The purge is resumed only to
  mark the database purged, and deletes nothing in the bucket, since another
  node may have created the id since.
- It cannot be read within 2 seconds (the bucket is unreachable, the
  credentials lack access, the bucket is missing or in another region), or
  it is missing but the conditions above do not all hold: the
  database still opens for reads, but stays fenced, and its writes are
  refused at once with `BACKUP_UNAVAILABLE`, since a write accepted now
  could be deleted later if the database turns out to be another node's.
  The check is retried in the background about every 5 seconds, with or
  without requests; once it passes, uploads and writes resume at once. An
  offloaded database is not restored until its check passes.

### Release

`POST /v1/databases/{id}/release` hands a database off from this node, so
another node can adopt it. It returns `200` with `{"released_txid": <n>}`,
the TXID of the snapshot that holds the database's last state. The release
closes the database (open streams are closed, new requests wait), uploads a
snapshot at its current TXID and checks it against the local file, flushes
the usage counters, writes the manifest with the tokens, every usage row and
the release point (`offload_txid` and `offload_checksum`), marks the database
released in the meta database, sets `owner.json` to `released` with a
conditional write, and deletes the local files. An offloaded database is
released without opening it: its offload snapshot is the release point.

Once the release has marked the row released it is never reverted: the
database is unavailable on this node until the release is complete.

The meta database keeps the row and its tokens as a tombstone. Client
requests with a token of a released database get `421` with
`{"error": "database is not on this node", "code": "database_not_on_node"}`,
so the router can look up the database's node and retry there; an id the
node never held still gets `404`. Admin calls that would change a released
database (token create and revoke, `PATCH`, `DELETE`, restore, usage
reset) also answer `421`; a token create or revoke that races the release
answers `421` too, never success for a change the release manifest lacks.
Once a database is released, the node writes and deletes nothing under its
`dbs/<id>/` again: no manifest, sync, snapshot, compaction or retention.
Purge never deletes a released database's `dbs/<id>/`.

Releasing a released database returns `200` with the same TXID; if an
earlier release stopped after marking the row and before writing
`owner.json`, this finishes it. Other answers:

- `404` `database not found`: unknown or deleted database.
- `409` `backups are not enabled`.
- `409` `database is owned by another node`: `owner.json` names another node
  or a later generation, or it and `manifest.json` are both missing although
  the database was created with a record (its owner purged it; see
  [Ownership check](#ownership-check) for when a missing record counts).
  `owner.json` is read before anything is uploaded, nothing is written to
  the bucket, the row becomes a released tombstone, and every later release
  of it answers the same without touching `owner.json`. For a missing
  record the local files are kept for an operator.
- `409` `database ownership record already says released`: `owner.json`
  already says released by this node while the database was local here.
  The row becomes a released tombstone without a snapshot or manifest; a
  later release returns `200`.
- `503` `database is busy` (`Retry-After`): an offload, restore, purge or
  cold start holds the database.
- `503` `could not back up database` (`Retry-After`): the snapshot, the usage
  flush or the manifest failed (for example, the bucket is down, or the final
  sync did not complete). Nothing changed.
- `503` `could not read database ownership` (`Retry-After`): `owner.json`
  could not be read before the release started, or it is missing but the
  missing record is not confirmed (the manifest is still there, or the node
  marker was not read yet). Nothing changed.
- `503` `could not record release; retry` (`Retry-After`): the database is
  released on this node but `owner.json` could not be marked released. The
  release is never undone, because a write that timed out can still land:
  the database stays unavailable on this node (clients get `421`) until the
  release is retried. A retry marks `owner.json` released and returns `200`;
  if `owner.json` meanwhile names another node, it answers `409`.

- `503` `release interrupted` (`Retry-After`): the release was cancelled or
  timed out (10 minutes), or the server is shutting down. Retry it.

If the server stops after the row is marked released and before the local
files are deleted, the next start deletes them (not those of a tombstone for
a missing record).

### Adopt

`POST /v1/databases/{id}/adopt` with an optional body `{"force": false}`
takes ownership of a database from the bucket. It writes `owner.json` naming
this node at the next generation, then records the database in the meta
database as offloaded, with the tenant, limits, deleted state and tokens of
its manifest. Nothing is downloaded: the first request restores it (see
[Cold start](#cold-start)), and tokens issued on the old node keep working,
since all nodes share the signing key. It returns `200` with
`{"owner_generation": <n>}`.

- Without `force`, `owner.json` must say `released`. The usage rows come
  from the release manifest, and the release point becomes the offload point
  the cold start checks the restored database against. Nothing is lost.
- **`"force": true` takes a database whose `owner.json` names another node.
  Only send it after the old node's VM has been powered off through the
  cloud API and confirmed terminated. sqlite-server cannot check this. If
  the old node is still running, both nodes write the same database's
  backups, and a later restore can be corrupt.** The usage rows come from
  the old node's last meta backup (`nodes/<node>/meta.db`, uploaded about
  once a minute), so up to about 1.5 minutes of counts can be lost; a node
  without a meta backup gives none. No offload point is taken: the old node
  may have uploaded changes after its last manifest, and the cold start
  restores everything it uploaded, checked by the LTX checksums. Up to about
  `--max-unsynced` of the old node's last writes can be lost.

Usage moves with the database: the adopting node's usage totals continue
from the old node's, and a database at its quota stays at it. A deleted
database stays deleted. Adopting a database this node gave away earlier
replaces its tombstone. If that tombstone is left by a release whose
`owner.json` write failed (`owner.json` still names this node), adopt writes
`owner.json` at the next generation anyway, so a late landing of the failed
write cannot mark the database released again. Other answers:

- `200` without a change: this node owns the database already.
- `404` `database not found`: the id is not valid.
- `404` `database not found in bucket`: the bucket has no manifest of it.
- `409` `backups are not enabled`.
- `409` `database is owned by node <node>; release it or force after
  terminating that node`: without `force`.
- `409` `database has no ownership record; force after terminating the node
  that serves it`: a database from before ownership records, without `force`.
  With `force` the record is created at generation 1.
- `409` `database ownership changed; retry` (`Retry-After`): `owner.json`
  changed while adopt wrote it. Nothing changed.
- `503` `could not read database ownership` or `could not read database from
  bucket` (`Retry-After`): `owner.json`, the manifest or, with `force`, the
  old node's meta backup could not be read. Nothing changed.
- `503` `could not update database ownership; retry` (`Retry-After`): the
  `owner.json` write failed and may have landed. A retry finishes the adopt.
- `503` `database is busy` (`Retry-After`): another operation holds the id.
- `503` `adopt interrupted` (`Retry-After`): the adopt was cancelled or timed
  out (10 minutes), or the server is shutting down. Retry it.
- `421` `database_not_on_node`: the node's own copy of a database from before
  ownership records turned out, on the ownership check, to belong to another
  node.
- `500`: `owner.json` names this node but the meta database could not take
  the row. A retry finishes the adopt at the same generation, without an
  offload point.

A database created before create stored a first snapshot, and never opened
on its old node, has no backup; once adopted its requests get `503`
`database has no backup` (see [Cold start](#cold-start)).

## Tiering

Offloading keeps databases that nobody uses only in the bucket, so a node's
disk holds the active ones. The first request to an offloaded database
restores it (a cold start). Tiering needs backups. Flags (each also reads
`SQLITE_SERVER_<FLAG>`):

- `--offload-after` (default `168h`): offload a database after this long
  without a client opening or closing it (see [Offload](#offload)). `0`
  disables offload. Setting it above 0 explicitly (by flag or
  `SQLITE_SERVER_OFFLOAD_AFTER`) without `--backup-url` is an error; the
  default is ignored while backups are off, and the server logs that offload is
  disabled.
- `--offload-concurrency` (default `4`): the most offloads the idle sweep runs
  at once.
- `--cold-start-timeout` (default `10s`): how long a request waits for an
  offloaded database to be restored before it gets HTTP 503 (see
  [Cold start](#cold-start)).
- `--restore-download-concurrency` (default `8`): the most range requests in
  flight while an offloaded database is restored.
- `--max-db-size` (default `1073741824`): the largest size limit a database can
  have; it bounds the cold start time (see [Size cap](#size-cap)).

### Offload

Every 10 minutes the server offloads databases that have had no client open or
close for `--offload-after`, at most `--offload-concurrency` at a time and at most 1000
per pass. Inactivity is the time since the last client open or close of the database;
admin calls that do not open it do not count. After an upgrade from a
version without tiering, inactivity of existing databases counts from the
upgrade. Databases open at the time are skipped, and so is a database a
client opens while the sweep is preparing to offload it: a sweep does not
close a client's streams. The admin offload below does. `POST /v1/databases/{id}/offload` offloads one database on demand and
returns 204; it returns 409 with backups disabled (`backups are disabled`), while another restore or
offload holds the database, or for one owned by another node, and 503 with
`Retry-After` when the database's backups are not caught up.

A database without a clean last stop (its final sync failed, or it was
created before create stored a first snapshot and never opened) is first opened by the offload itself, so its backup catches up or
starts as on any open; this open does not count as a use. If its backup
cannot catch up (for example, the bucket is down), the offload fails and
nothing changes. An offload then closes the database (open streams are
closed and its final sync runs), uploads a snapshot at its current TXID, reads the snapshot back and
checks that the database it holds matches the local file byte for byte,
writes the manifest with the offload point (`offload_txid`, the snapshot's
TXID, and `offload_checksum`, the CRC-64 of the database file), marks the
database offloaded in the meta database and only then deletes its local files:
the local copy is deleted only after the bucket copy is verified. If any
step before the mark fails (including a final sync that did not complete),
the database stays local and a later sweep retries it. If the server stops
between the mark and the deletion, the next start deletes the files.

An offloaded database runs no backup maintenance, so retention never deletes
its snapshot.

### Cold start

The first client request to an offloaded database restores it from the
bucket. Concurrent requests share one restore. Each request waits at most
`--cold-start-timeout`, then gets HTTP 503 with `Retry-After: 1`
(`"database is being restored from backup"`); the restore keeps running, so
a retry finds the database ready. The restore needs about 1x the database's size of extra free disk, beside
the space the database takes once restored. It downloads the offload snapshot
(and any later LTX files) with up to `--restore-download-concurrency` range
requests, verifies the LTX checksums, and checks that the restored file has
the offload point's TXID and CRC-64. It does not run `PRAGMA
integrity_check`; the restore endpoint does. The database then becomes
active, its offload point is cleared, and its backup continues the existing
chain from the restored TXID, so no snapshot is uploaded.

If the restore fails, or the restored file does not match the offload point,
no local file is left, the database stays offloaded, the error is logged,
and requests get HTTP 503; the next request tries again. A database with no
snapshot in the bucket is never served as an empty database, since a listing
that missed the snapshot would then hide its data: requests get HTTP 503
`database has no backup` and the error is logged. This only happens to a
database created before create stored a first snapshot and never opened;
such a database cannot cold start, and it is offloaded through recover or
adopt. While a restore
runs, `DELETE /v1/databases/{id}` returns 503 with `Retry-After`, and
restore and offload return 409. A shutdown cancels the restores in progress;
their databases stay offloaded.

At startup the server also deletes the temporary files (`restore-*`) left in
database directories by restores that did not finish.

### Size cap

`--max-db-size` (default 1 GiB) is the largest `max_size_bytes` a database can
have; larger values are rejected with `400` on create and update. The cold
start time grows with the size of the database, so the cap sets the worst
case. Choose it with `bench-restore` (next section): the target is a p99 cold
start under 5 s at the cap, on the production VM type and bucket class.

#### Measuring cold starts

`sqlite-server bench-restore` measures restore times, to choose
`--max-db-size` (the target is a p99 cold start under 5 s at the cap). Run it
on the production VM type against the production bucket class:

```
sqlite-server bench-restore --backup-url s3://bucket \
  --sizes 64MiB,256MiB,1GiB --runs 5 --concurrency 8
```

For each size it builds a database of random 200-byte rows with an index in
the temporary directory (set `TMPDIR` for a larger disk; it needs the size
plus the restored copy), uploads it under `bench/<random>/` in the bucket,
restores it `--runs` times and deletes the prefix, also on errors and on
interrupt. `--sizes` takes `KiB`, `MiB` and `GiB` suffixes. `--concurrency`
is the `--restore-download-concurrency` value to test; `--engine` and
`--engine-lib` select the engine as for `serve`.

Each line has the size, the p50, p99 and max of the whole cold start
(restore, opening the file, `SELECT count(*)`), then the p50 of each phase:
`download` (planning and fetching), `verify` (checksums), `swap` and
`first-query`. Integrity checking is skipped, as in a cold start. With
`--runs 1` the three totals are the same value. Choose `--max-db-size` as the
largest size whose p99 is under 5 s, and raise `--cold-start-timeout` if the
chosen cap needs it. If `download` dominates, try a higher `--concurrency`.

## Admin API

The admin listener (`--admin-listen`, default `127.0.0.1:8081`) takes
`Authorization: Bearer <admin token>`. Keep it on a private network. Errors are
JSON, `{"error": "..."}`. A database that was released to another node answers
`421` with `"code": "database_not_on_node"` on the endpoints that would read or
change it here, and an unknown or deleted one answers `404`.

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/databases` | Create a database (`id`, `tenant_id`, `max_size_bytes`). With backups on see [Ownership](#ownership): `201`, `409` or `503`. |
| `GET /v1/databases`, `GET /v1/databases/{id}` | List and read. |
| `PATCH /v1/databases/{id}` | Update limits and quotas. |
| `DELETE /v1/databases/{id}`, `POST /v1/databases/{id}/undelete` | Delete, and undelete within `--deleted-retention` (see [Undelete and purge](#undelete-and-purge)). |
| `POST /v1/tokens`, `DELETE /v1/tokens/{jti}` | Create and revoke a database token (see below). |
| `GET /v1/databases/{id}/usage`, `POST /v1/databases/{id}/usage/reset`, `GET /v1/usage` | Usage (see "Usage metering and quotas"). |
| `GET /v1/databases/{id}/backup` | Backup status. |
| `POST /v1/databases/{id}/restore` | Restore from backup (see [Restore](#restore)). |
| `POST /v1/databases/{id}/offload` | Offload one database: `204`, `409`, `503` (see [Offload](#offload)). |
| `POST /v1/databases/{id}/release` | Hand a database to another node: `200` `{"released_txid"}` (see [Release](#release)). |
| `POST /v1/databases/{id}/adopt` | Take a database from the bucket: `200` `{"owner_generation"}` (see [Adopt](#adopt)). |
| `GET /v1/node` | Node capacity and backup health (below). |

Tokens are per database: tenant tokens were removed, and `POST /v1/tokens`
requires `database_id` (a `tenant_id` gets `400`). With backups on, creating
and revoking a token write the database's manifest synchronously before they
return, so the node that takes the database over knows the token and its
revocation. If the bucket is down, a create answers `503` `could not record
token in backup` and the token is not recorded; a revoke answers `503` `could
not record token revocation in backup`, but the token stays revoked on this
node and the manifest is written again by the next sweep (every minute).

### Node status

`GET /v1/node` reports the node's capacity and backup health, for the parent's placement decisions:

```json
{"node_id":"node-a","owned":12,"open":3,"offloaded":7,"released":1,
 "data_disk_used_bytes":0,"data_disk_free_bytes":0,
 "temp_disk_used_bytes":0,"temp_disk_free_bytes":0,
 "memory_bytes":0,"max_db_size_bytes":1073741824,
 "oldest_unsynced_write_age_seconds":0}
```

- `owned`: live databases this node owns, active or offloaded. `offloaded`: those held only in the bucket. `released`: live databases handed to another node. The counts are cached for up to 10 seconds. `open`: databases open now.
- `data_disk_*` and `temp_disk_*`: used and free bytes of the filesystems holding `--data-dir` and the engine temp dir (`--engine-temp-dir`, else the system temp dir). Used is blocks in use times block size; free is what a non-root process can use.
- `memory_bytes`: memory mapped by the Go runtime. `max_db_size_bytes`: the `--max-db-size` limit.
- `oldest_unsynced_write_age_seconds`: the largest age of unshipped backup frames over open databases. `node_id` is empty and this is 0 when backups are off.

## Sizing open databases

`--max-open` (default `10000`) is a soft limit on open databases. When it is
reached, the least recently used unreferenced database is closed. Memory is
about the number of open databases times 0.5 MB. Under churn, the number of
open databases is about the open rate times `--idle-timeout`. Choose
`--max-open` so that the limit times 0.5 MB fits in memory. With backups on,
add the upload memory (see `--backup-upload-concurrency` under Backups): the
concurrency times the per-upload figure for your backend, up to 4 GiB on S3 at
the default. The file descriptor limit also scales with `--max-open`.

## Releases

`make release` writes `dist/sqlite-server-<version>-linux-<arch>.tar.gz` for
linux/amd64, and for linux/arm64 when `lib/linux_arm64/libsqlite_server_sqlite3.so`
exists (run `make engine` for each first). `<version>` is
`git describe --tags --always --dirty` and is what `sqlite-server version`
prints. The build fails when the engine library needs a glibc newer than 2.36. It needs
`objdump` (binutils) for that check. The script refuses to build from a dirty
working tree; set `ALLOW_DIRTY=1` for a build that will not be shipped (the
smoke and release tests do).

The tarball unpacks to `sqlite-server-<version>/`:

```
bin/sqlite-server
lib/linux_<arch>/libsqlite_server_sqlite3.so
LICENSE
THIRD_PARTY_LICENSES
```

`bin/sqlite-server` finds the library at `../lib/linux_<arch>/` relative to
itself, so the unpacked directory runs from any location. The Turso profile
library (`libturso_sqlite3`) is not included.

`go test -tags release ./test/release/` builds a release and checks its contents.

## Deployment

`deploy/linux/` has a systemd unit, a Caddyfile and install scripts for one Linux host. See [deploy/linux/README.md](deploy/linux/README.md).

## Development

Tests need the engine library: run `make engine` first (`make test` and `make e2e` do it for you). It needs a C compiler, `make`, `patch`, `curl`, `tar` and `readelf` (Linux) or `otool` (macOS). `make build` copies the library next to `bin/sqlite-server`. `REQUIRE_ENGINE_LIB=1` makes a missing sqlite library fail tests instead of skipping them. To also test the incomplete Turso profile, run `ENGINE=turso make engine` (needs Rust) and set `REQUIRE_TURSO_LIB=1`; CI does not build or test it.

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) with a required scope that names a feature, not a package: `admin`, `auth`, `backup`, `deploy`, `deps`, `dev`, `docs`, `engine`, `hrana`, `meta`, `metering`, `observability`, `release` or `server` (for example `fix(backup): ...`). Tests take the scope of the feature they test. `.commitlintrc.js` says what each scope covers. Run `pnpm install` (Node 24) once to install the `commit-msg` hook that checks them.

CI (`.github/workflows/ci.yml`) runs format, vet, build, the tests with and without the race detector, the end-to-end tests, the release package and smoke test on Debian 12, the deployment tests, the sqlite engine build on every platform, and the commit message check. Branch protection should require only its `ci` job.

## End-to-end tests

`go test -tags e2e ./test/e2e/` runs the Go client tests against the sqlite
engine and fails if its library is missing. `make e2e` also runs
`@libsql/client` and `@tursodatabase/serverless` in a `node:22` Docker container.

## Third-party notices

`third_party/sqlite-row-counts/` holds the vendored row-count patch for SQLite
(from Cloudflare workerd, Apache-2.0; the counter design comes from libSQL,
MIT) with its licenses and provenance. SQLite itself is in the public domain.
