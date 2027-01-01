package meta

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type Limits struct{ MaxSizeBytes, RowsReadQuota, RowsWrittenQuota *int64 } // nil = unchanged

// UpdateLimits applies l to the live database id and returns the stored row.
// It sets updated_at to now, or to one millisecond past the stored value if
// that is not earlier, so each change gets a new version.
func (s *Store) UpdateLimits(ctx context.Context, id string, l Limits, now time.Time) (Database, error) {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return Database{}, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET
			max_size_bytes = COALESCE(?, max_size_bytes),
			rows_read_quota = COALESCE(?, rows_read_quota),
			rows_written_quota = COALESCE(?, rows_written_quota),
			updated_at = MAX(?, updated_at + 1)
		WHERE id = ? AND deleted_at IS NULL`,
		l.MaxSizeBytes, l.RowsReadQuota, l.RowsWrittenQuota, ms(now), id)
	if err := requireAffected(res, err); err != nil {
		return Database{}, err
	}
	if err := markManifestPending(ctx, tx, id); err != nil {
		return Database{}, err
	}
	d, err := getDatabase(ctx, tx, id)
	if err != nil {
		return Database{}, err
	}
	if err := tx.Commit(); err != nil {
		return Database{}, err
	}
	return d, nil
}

func (s *Store) SetStorage(ctx context.Context, id string, bytes int64, at time.Time) error {
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx,
		`UPDATE databases SET storage_bytes = ?, storage_sampled_at = ? WHERE id = ? AND deleted_at IS NULL`,
		bytes, ms(at), id)
	return requireAffected(res, err)
}

type UsageDelta struct {
	DatabaseID, TenantID, Month string
	RowsRead, RowsWritten       uint64
	Active                      bool
}

type Usage struct {
	DatabaseID, TenantID, Month                            string
	RowsRead, RowsWritten, QuotaRowsRead, QuotaRowsWritten uint64
	Active                                                 bool
	UpdatedAt                                              time.Time
	StorageBytes                                           int64
}

func (s *Store) ApplyUsage(ctx context.Context, deltas []UsageDelta, now time.Time) error {
	if len(deltas) == 0 {
		return nil
	}
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO usage (database_id, month, tenant_id, rows_read, rows_written, quota_rows_read, quota_rows_written, active, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(database_id, month) DO UPDATE SET
			rows_read = rows_read + excluded.rows_read,
			rows_written = rows_written + excluded.rows_written,
			quota_rows_read = quota_rows_read + excluded.quota_rows_read,
			quota_rows_written = quota_rows_written + excluded.quota_rows_written,
			active = MAX(active, excluded.active),
			updated_at = excluded.updated_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, d := range deltas {
		active := 0
		if d.Active {
			active = 1
		}
		if _, err := stmt.ExecContext(ctx, d.DatabaseID, d.Month, d.TenantID,
			int64(d.RowsRead), int64(d.RowsWritten), int64(d.RowsRead), int64(d.RowsWritten), active, ms(now)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

const usageSelect = `SELECT d.id, d.tenant_id, d.storage_bytes,
	COALESCE(u.rows_read, 0), COALESCE(u.rows_written, 0),
	COALESCE(u.quota_rows_read, 0), COALESCE(u.quota_rows_written, 0),
	COALESCE(u.active, 0), u.updated_at
	FROM databases d LEFT JOIN usage u ON u.database_id = d.id AND u.month = ?`

func scanUsage(r interface{ Scan(...any) error }, month string) (Usage, error) {
	u := Usage{Month: month}
	var rr, rw, qr, qw, active int64
	var updated sql.NullInt64
	if err := r.Scan(&u.DatabaseID, &u.TenantID, &u.StorageBytes, &rr, &rw, &qr, &qw, &active, &updated); err != nil {
		return Usage{}, err
	}
	u.RowsRead, u.RowsWritten, u.QuotaRowsRead, u.QuotaRowsWritten = uint64(rr), uint64(rw), uint64(qr), uint64(qw)
	u.Active = active != 0
	if t := toTimePtr(updated); t != nil {
		u.UpdatedAt = *t
	}
	return u, nil
}

// GetUsage returns zero counters when the database has no usage row for the
// month. It returns ErrNotFound for a released database: its usage is
// reported by the node that owns it.
func (s *Store) GetUsage(ctx context.Context, id, month string) (Usage, error) {
	u, err := scanUsage(s.r.QueryRowContext(ctx, usageSelect+` WHERE d.id = ? AND d.state != 'released'`, month, id), month)
	if errors.Is(err, sql.ErrNoRows) {
		var released bool
		err := s.r.QueryRowContext(ctx, `SELECT 1 FROM databases WHERE id = ? AND state = 'released'`, id).Scan(&released)
		switch {
		case err == nil:
			return Usage{}, ErrNotFound
		case !errors.Is(err, sql.ErrNoRows):
			return Usage{}, err
		}
		return Usage{DatabaseID: id, Month: month}, nil
	}
	return u, err
}

// ListUsage returns every non-deleted database plus deleted databases that
// have usage in the month. Released databases are left out: the node that
// owns them reports their usage.
func (s *Store) ListUsage(ctx context.Context, month, tenantID string) ([]Usage, error) {
	q := usageSelect + ` WHERE (d.deleted_at IS NULL OR u.database_id IS NOT NULL) AND d.state != 'released'`
	args := []any{month}
	if tenantID != "" {
		q += ` AND d.tenant_id = ?`
		args = append(args, tenantID)
	}
	q += ` ORDER BY d.id`
	rows, err := s.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Usage{}
	for rows.Next() {
		u, err := scanUsage(rows, month)
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// ListUsageRows returns every usage row of database dbID, all months, in
// month order. StorageBytes is not set.
func (s *Store) ListUsageRows(ctx context.Context, dbID string) ([]Usage, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT database_id, tenant_id, month, rows_read, rows_written, quota_rows_read, quota_rows_written, active, updated_at
		FROM usage WHERE database_id = ? ORDER BY month`, dbID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Usage
	for rows.Next() {
		var u Usage
		var rr, rw, qr, qw, active, updated int64
		if err := rows.Scan(&u.DatabaseID, &u.TenantID, &u.Month, &rr, &rw, &qr, &qw, &active, &updated); err != nil {
			return nil, err
		}
		u.RowsRead, u.RowsWritten, u.QuotaRowsRead, u.QuotaRowsWritten = uint64(rr), uint64(rw), uint64(qr), uint64(qw)
		u.Active = active != 0
		u.UpdatedAt = toTime(updated)
		out = append(out, u)
	}
	return out, rows.Err()
}

// InsertUsageRows replaces the usage rows of database dbID with rows, inside
// tx, recording them under tenantID. The DatabaseID and TenantID of rows are
// ignored; a zero UpdatedAt is stored as 0.
func (s *Store) InsertUsageRows(ctx context.Context, tx *sql.Tx, dbID, tenantID string, rows []Usage) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM usage WHERE database_id = ?`, dbID); err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO usage (database_id, month, tenant_id, rows_read, rows_written, quota_rows_read, quota_rows_written, active, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, u := range rows {
		active := 0
		if u.Active {
			active = 1
		}
		var updated int64
		if !u.UpdatedAt.IsZero() {
			updated = ms(u.UpdatedAt)
		}
		if _, err := stmt.ExecContext(ctx, dbID, u.Month, tenantID,
			int64(u.RowsRead), int64(u.RowsWritten), int64(u.QuotaRowsRead), int64(u.QuotaRowsWritten), active, updated); err != nil {
			return err
		}
	}
	return nil
}

// ResetQuotaUsage zeroes the quota counters only; billing counters are kept.
func (s *Store) ResetQuotaUsage(ctx context.Context, id, month string) error {
	_, err := s.w.ExecContext(ctx,
		`UPDATE usage SET quota_rows_read = 0, quota_rows_written = 0 WHERE database_id = ? AND month = ?`, id, month)
	return err
}

type StorageSample struct {
	DatabaseID string
	Bytes      int64
	At         time.Time
}

// SetStorages records the samples in one transaction and returns the ids of
// the rows it updated. Missing and deleted databases are skipped.
func (s *Store) SetStorages(ctx context.Context, samples []StorageSample) ([]string, error) {
	if len(samples) == 0 {
		return nil, nil
	}
	defer func() {
		ids := make([]string, len(samples))
		for i, sm := range samples {
			ids[i] = sm.DatabaseID
		}
		s.dbs.remove(ids...)
	}()
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx,
		`UPDATE databases SET storage_bytes = ?, storage_sampled_at = ? WHERE id = ? AND deleted_at IS NULL
		   AND (storage_sampled_at IS NULL OR storage_sampled_at <= ?)`)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	var updated []string
	for _, sm := range samples {
		res, err := stmt.ExecContext(ctx, sm.Bytes, ms(sm.At), sm.DatabaseID, ms(sm.At))
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n > 0 {
			updated = append(updated, sm.DatabaseID)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return updated, nil
}
