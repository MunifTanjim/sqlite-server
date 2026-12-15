# sqlite-server

Server-side code, whether serverless functions that scale to zero or always-on servers, needs a database. This project is a Turso Cloud-style offering: customers create as many SQLite databases as they want, define their own schemas, connect with existing libSQL/Turso client SDKs over the Hrana HTTP protocol, and pay by usage. It is a Go server on top of Turso (the Rust SQLite rewrite), running on infrastructure the operator controls, with near-zero cost per idle database.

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
  `--engine capi` interrupts running statements.
- The `temp` schema is not available: `CREATE TEMP ...` and `temp.`-qualified
  names are rejected with `BLOCKED`, because TEMP storage is not bounded by the
  database size limit. This also rejects a table alias or CTE named `temp` used
  as a qualifier.

## Engine and statement timeout

- `--engine capi|turso` (default `capi`, env `SQLITE_SERVER_ENGINE`). `capi`
  loads upstream's `libturso_sqlite3` at runtime, supports interrupting
  statements and counts rows read and written. `turso` is the previous
  adapter and logs a warning at startup.
- `--engine-lib PATH` (env `SQLITE_SERVER_ENGINE_LIB`): the library for `capi`.
  Default: `libturso_sqlite3.so` (`.dylib` on macOS) next to the executable.
  Startup fails if the library is missing or lacks a required symbol; build it
  with `make engine`.
- `--statement-timeout DURATION` (default `30s`, env
  `SQLITE_SERVER_STATEMENT_TIMEOUT`): a statement that runs longer is interrupted
  and fails with code `SQLITE_INTERRUPT` and message
  `statement timed out after 30s`. It applies to each execute, batch step,
  cursor step and to a whole sequence.

## Development

Rust is needed only to build the engine library (`libturso_sqlite3`, built from upstream Turso source). Run `make engine` once, then `make build`; the library is copied next to `bin/sqlite-server`.

## End-to-end tests

`go test -tags e2e ./test/e2e/` runs the Go client tests, on the `capi` engine
when the library is built (`make engine`) and on `turso` otherwise. `make e2e` also runs
`@libsql/client` and `@tursodatabase/serverless` in a `node:22` Docker container.
