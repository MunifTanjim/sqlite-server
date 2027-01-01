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

const schemaV3 = `
CREATE TABLE backups (
	database_id TEXT PRIMARY KEY, chain INTEGER NOT NULL DEFAULT 0, txid INTEGER NOT NULL DEFAULT 0,
	wal_salt1 INTEGER NOT NULL DEFAULT 0, wal_salt2 INTEGER NOT NULL DEFAULT 0,
	wal_cksum1 INTEGER NOT NULL DEFAULT 0, wal_cksum2 INTEGER NOT NULL DEFAULT 0,
	wal_offset INTEGER NOT NULL DEFAULT 0, sealed INTEGER NOT NULL DEFAULT 0,
	clean_checksum INTEGER, last_sync_at INTEGER, last_snapshot_at INTEGER,
	last_error TEXT, last_error_at INTEGER, updated_at INTEGER NOT NULL);
ALTER TABLE databases ADD COLUMN purged_at INTEGER;
`

const schemaV4 = `
ALTER TABLE databases ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0;
UPDATE databases SET updated_at = COALESCE(deleted_at, created_at);
`

const schemaV5 = `
ALTER TABLE backups ADD COLUMN manifest_pending INTEGER NOT NULL DEFAULT 0;
CREATE INDEX backups_manifest_pending ON backups(database_id) WHERE manifest_pending = 1;
`

const schemaV6 = `
INSERT INTO backups (database_id, updated_at, manifest_pending)
SELECT id, 0, 1 FROM databases WHERE purged_at IS NULL
ON CONFLICT(database_id) DO UPDATE SET manifest_pending = 1;
`

// schemaV7 adds the tiering and ownership columns. last_used_at of existing
// rows is set to the migration time (in milliseconds): the first offload
// sweep after an upgrade would otherwise take every database for idle since
// its creation.
const schemaV7 = `
ALTER TABLE databases ADD COLUMN state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active','offloaded','released'));
ALTER TABLE databases ADD COLUMN last_used_at INTEGER;
ALTER TABLE databases ADD COLUMN owner_generation INTEGER NOT NULL DEFAULT 0;
UPDATE databases SET last_used_at = CAST(strftime('%s', 'now') AS INTEGER) * 1000 WHERE last_used_at IS NULL;
`

const schemaV8 = `
ALTER TABLE databases ADD COLUMN offload_txid INTEGER;
ALTER TABLE databases ADD COLUMN offload_checksum INTEGER;
`

// schemaV9 adds manifest_gen, a counter every flagging of the manifest
// increments, so a manifest writer clears only the flag it observed.
const schemaV9 = `
ALTER TABLE backups ADD COLUMN manifest_gen INTEGER NOT NULL DEFAULT 0;
`

// schemaV10 adds owned_elsewhere, set on a released row that became a
// tombstone because its ownership record named another node; such a row was
// never released by this node.
const schemaV10 = `
ALTER TABLE databases ADD COLUMN owned_elsewhere INTEGER NOT NULL DEFAULT 0;
`

// schemaV11 adds purge_started_at, set before a purge deletes the backup,
// so a purge cut short after the ownership record is gone is resumed, not
// taken for a database another node purged.
const schemaV11 = `
ALTER TABLE databases ADD COLUMN purge_started_at INTEGER;
`

// schemaV12 adds owner_absent, set with owned_elsewhere on a released row
// that became a tombstone because its ownership record was gone (and its
// manifest too) although the database was created with one. Such a row
// keeps its local files for an operator; see tier.Tierer.CleanLeftovers.
const schemaV12 = `
ALTER TABLE databases ADD COLUMN owner_absent INTEGER NOT NULL DEFAULT 0;
`

// schemaV13 adds tombstone_of_release, set with owner_absent on a tombstone
// made of a row this node had already marked released: such a row never
// becomes local again, even if its ownership record returns.
const schemaV13 = `
ALTER TABLE databases ADD COLUMN tombstone_of_release INTEGER NOT NULL DEFAULT 0;
`

// migrations[i] upgrades the schema from user_version i to i+1. Migration 1 is
// idempotent because plan 1 metadata files are at user_version 0 with its tables present.
var migrations = []string{schemaV1, schemaV2, schemaV3, schemaV4, schemaV5, schemaV6, schemaV7, schemaV8, schemaV9, schemaV10, schemaV11, schemaV12, schemaV13}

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
