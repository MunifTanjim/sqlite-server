# SQLite row-count patch

`0001-row-counts-plain.patch` adds rows-read and rows-written counters to SQLite
(`sqlite3_stmt_status`).

- Source: https://github.com/cloudflare/workerd/blob/8cd68e7b7a161d6efd5b30b945b2b17fec589b6b/patches/sqlite/0001-row-counts-plain.patch
- Commit: `8cd68e7b7a161d6efd5b30b945b2b17fec589b6b`
- Applies to: SQLite 3.54.1
- The counter design comes from libSQL (`LICENSE-libsql`, MIT).
- The patch is licensed as workerd (`LICENSE`, Apache-2.0).
- No local changes: the patch is vendored byte-for-byte.

`scripts/build-engine.sh` applies it with `patch -p1` to the pinned SQLite source.
