# sqlite-server

Server-side code, whether serverless functions that scale to zero or always-on servers, needs a database. This project is a Turso Cloud-style offering: customers create as many SQLite databases as they want, define their own schemas, connect with existing libSQL/Turso client SDKs over the Hrana HTTP protocol, and pay by usage. It is a Go server on top of Turso (the Rust SQLite rewrite), running on infrastructure the operator controls, with near-zero cost per idle database.

See `docs/superpowers/specs/2026-12-14-sqlite-server-design.md` for the design.
