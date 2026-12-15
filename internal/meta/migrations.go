package meta

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
)

//go:embed schema.sql
var schemaV1 string

const schemaV2 = `
ALTER TABLE databases ADD COLUMN rows_read_quota INTEGER NOT NULL DEFAULT 0;
ALTER TABLE databases ADD COLUMN rows_written_quota INTEGER NOT NULL DEFAULT 0;
ALTER TABLE databases ADD COLUMN storage_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE databases ADD COLUMN storage_sampled_at INTEGER;
CREATE TABLE usage (
	database_id TEXT NOT NULL, month TEXT NOT NULL, tenant_id TEXT NOT NULL DEFAULT '',
	rows_read INTEGER NOT NULL DEFAULT 0, rows_written INTEGER NOT NULL DEFAULT 0,
	quota_rows_read INTEGER NOT NULL DEFAULT 0, quota_rows_written INTEGER NOT NULL DEFAULT 0,
	active INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL,
	PRIMARY KEY (database_id, month));
CREATE INDEX usage_month_tenant ON usage(month, tenant_id);
`

// migrations[i] upgrades the schema from user_version i to i+1. Migration 1 is
// idempotent because plan 1 metadata files are at user_version 0 with its tables present.
var migrations = []string{schemaV1, schemaV2}

func migrate(ctx context.Context, db *sql.DB) error {
	var version int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	for i := version; i < len(migrations); i++ {
		if err := applyMigration(ctx, db, i); err != nil {
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
	}
	return nil
}

func applyMigration(ctx context.Context, db *sql.DB, i int) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, migrations[i]); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, i+1)); err != nil {
		return err
	}
	return tx.Commit()
}
