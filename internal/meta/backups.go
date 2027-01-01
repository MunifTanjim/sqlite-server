package meta

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// BackupState is the replication position of one database (table backups).
type BackupState struct {
	DatabaseID string
	Chain      int64
	TXID       uint64

	WALSalt1, WALSalt2, WALCksum1, WALCksum2 uint32
	WALOffset                                int64
	Sealed                                   bool

	CleanChecksum              *int64
	LastSyncAt, LastSnapshotAt *time.Time
	LastError                  string
	LastErrorAt                *time.Time
	UpdatedAt                  time.Time
}

// GetBackupState returns the zero state, without error, when id has none.
func (s *Store) GetBackupState(ctx context.Context, id string) (BackupState, error) {
	var b BackupState
	var txid int64
	var salt1, salt2, ck1, ck2 int64
	var sealed int64
	var clean, lastSync, lastSnap, lastErrAt sql.NullInt64
	var lastErr sql.NullString
	var updated int64
	err := s.r.QueryRowContext(ctx,
		`SELECT database_id, chain, txid, wal_salt1, wal_salt2, wal_cksum1, wal_cksum2, wal_offset, sealed,
			clean_checksum, last_sync_at, last_snapshot_at, last_error, last_error_at, updated_at
		FROM backups WHERE database_id = ?`, id).
		Scan(&b.DatabaseID, &b.Chain, &txid, &salt1, &salt2, &ck1, &ck2, &b.WALOffset, &sealed,
			&clean, &lastSync, &lastSnap, &lastErr, &lastErrAt, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return BackupState{}, nil
	}
	if err != nil {
		return BackupState{}, err
	}
	b.TXID = uint64(txid)
	b.WALSalt1, b.WALSalt2, b.WALCksum1, b.WALCksum2 = uint32(salt1), uint32(salt2), uint32(ck1), uint32(ck2)
	b.Sealed = sealed != 0
	if clean.Valid {
		v := clean.Int64
		b.CleanChecksum = &v
	}
	b.LastSyncAt = toTimePtr(lastSync)
	b.LastSnapshotAt = toTimePtr(lastSnap)
	b.LastError = lastErr.String
	b.LastErrorAt = toTimePtr(lastErrAt)
	b.UpdatedAt = toTime(updated)
	return b, nil
}

// PutBackupState inserts or replaces the state of b.DatabaseID. It returns
// once the state is committed, or with an error; when ctx ends first it
// returns ctx.Err(), and the state may still be written if the writer had
// already taken it. It returns ErrClosed once Close has begun.
func (s *Store) PutBackupState(ctx context.Context, b BackupState) error {
	return s.states.put(ctx, b, false)
}

// PutBackupStateUrgent is PutBackupState for saves that must not wait behind
// routine ones: queued urgent states are written first.
func (s *Store) PutBackupStateUrgent(ctx context.Context, b BackupState) error {
	return s.states.put(ctx, b, true)
}

// PutBackupStatePromotable is PutBackupState, except that once promote is
// closed a still-queued b moves to the urgent lane, keeping its place in the
// order of saves for its id. A nil promote never closes.
func (s *Store) PutBackupStatePromotable(ctx context.Context, b BackupState, promote <-chan struct{}) error {
	return s.states.putPromotable(ctx, b, promote)
}

func putBackupStateTx(ctx context.Context, x execer, b BackupState) error {
	var clean, lastErr any
	if b.CleanChecksum != nil {
		clean = *b.CleanChecksum
	}
	if b.LastError != "" {
		lastErr = b.LastError
	}
	sealed := 0
	if b.Sealed {
		sealed = 1
	}
	_, err := x.ExecContext(ctx,
		`INSERT INTO backups (database_id, chain, txid, wal_salt1, wal_salt2, wal_cksum1, wal_cksum2, wal_offset, sealed,
			clean_checksum, last_sync_at, last_snapshot_at, last_error, last_error_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(database_id) DO UPDATE SET
			chain = excluded.chain, txid = excluded.txid,
			wal_salt1 = excluded.wal_salt1, wal_salt2 = excluded.wal_salt2,
			wal_cksum1 = excluded.wal_cksum1, wal_cksum2 = excluded.wal_cksum2,
			wal_offset = excluded.wal_offset, sealed = excluded.sealed,
			clean_checksum = excluded.clean_checksum, last_sync_at = excluded.last_sync_at,
			last_snapshot_at = excluded.last_snapshot_at, last_error = excluded.last_error,
			last_error_at = excluded.last_error_at, updated_at = excluded.updated_at`,
		b.DatabaseID, b.Chain, int64(b.TXID), int64(b.WALSalt1), int64(b.WALSalt2), int64(b.WALCksum1), int64(b.WALCksum2),
		b.WALOffset, sealed, clean, msPtr(b.LastSyncAt), msPtr(b.LastSnapshotAt), lastErr, msPtr(b.LastErrorAt), ms(b.UpdatedAt))
	return err
}

// DeleteBackupState removes the state of id; a missing row is not an error.
// It goes through the backup-state queue on the urgent lane, so it is
// ordered after every save for id queued before it, and waits like
// PutBackupState.
func (s *Store) DeleteBackupState(ctx context.Context, id string) error {
	return s.states.del(ctx, id)
}

// MarkManifestPending flags id as having a manifest write pending. It creates
// the backup row, with the zero state, when none exists.
func (s *Store) MarkManifestPending(ctx context.Context, id string) error {
	return markManifestPending(ctx, s.w, id)
}

// execer is the ExecContext method shared by *sql.DB and *sql.Tx, so the flag
// can be set inside the transaction of a row change.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// markManifestPending sets the flag of id and increments its generation, so
// a writer that read an earlier generation cannot clear this flag.
func markManifestPending(ctx context.Context, x execer, id string) error {
	_, err := x.ExecContext(ctx,
		`INSERT INTO backups (database_id, updated_at, manifest_pending, manifest_gen) VALUES (?, 0, 1, 1)
		ON CONFLICT(database_id) DO UPDATE SET manifest_pending = 1, manifest_gen = manifest_gen + 1`, id)
	return err
}

// ClearManifestPending clears the flag of id only if it was not set again
// after the writer read generation gen with ManifestPending, and the manifest
// written matches the current row: the databases row of id has updated_at =
// ms(written), or no unpurged row exists for id. Callers pass the zero time
// when they found no row. A missing backups row is not an error.
func (s *Store) ClearManifestPending(ctx context.Context, id string, written time.Time, gen int64) error {
	_, err := s.w.ExecContext(ctx,
		`UPDATE backups SET manifest_pending = 0 WHERE database_id = ?1 AND manifest_gen = ?3 AND (
			EXISTS (SELECT 1 FROM databases WHERE id = ?1 AND updated_at = ?2)
			OR NOT EXISTS (SELECT 1 FROM databases WHERE id = ?1 AND purged_at IS NULL))`,
		id, ms(written), gen)
	return err
}

// ManifestPending reports whether id is flagged, and the generation of the
// flag for ClearManifestPending. It returns false and 0 when id has no
// backups row. A writer reads it before reading what it writes.
func (s *Store) ManifestPending(ctx context.Context, id string) (pending bool, gen int64, err error) {
	var p int64
	err = s.r.QueryRowContext(ctx, `SELECT manifest_pending, manifest_gen FROM backups WHERE database_id = ?`, id).Scan(&p, &gen)
	if errors.Is(err, sql.ErrNoRows) {
		return false, 0, nil
	}
	return p != 0, gen, err
}

// ListManifestPending returns the ids flagged by MarkManifestPending, in id
// order. Released databases are left out: their manifest belongs to the node
// that owns them, so their flag stays set and is never written.
func (s *Store) ListManifestPending(ctx context.Context) ([]string, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT b.database_id FROM backups b LEFT JOIN databases d ON d.id = b.database_id
		WHERE b.manifest_pending = 1 AND COALESCE(d.state, '') != 'released' ORDER BY b.database_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// FlushBackupStates returns once every backup-state save and delete queued
// or being written when it is called has been written or has failed,
// including saves whose callers have given up, or when ctx ends.
func (s *Store) FlushBackupStates(ctx context.Context) error {
	return s.states.flush(ctx)
}
