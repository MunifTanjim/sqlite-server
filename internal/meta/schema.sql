CREATE TABLE IF NOT EXISTS databases (
	id             TEXT PRIMARY KEY,
	tenant_id      TEXT NOT NULL DEFAULT '',
	created_at     INTEGER NOT NULL,
	deleted_at     INTEGER,
	max_size_bytes INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS databases_tenant ON databases(tenant_id);

CREATE TABLE IF NOT EXISTS tokens (
	jti         TEXT PRIMARY KEY,
	database_id TEXT NOT NULL,
	tenant_id   TEXT NOT NULL DEFAULT '',
	access      TEXT NOT NULL CHECK (access IN ('rw', 'ro')),
	created_at  INTEGER NOT NULL,
	expires_at  INTEGER,
	revoked_at  INTEGER
);
