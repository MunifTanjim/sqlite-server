package meta

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"time"

	"modernc.org/sqlite"
)

var (
	ErrNotFound  = errors.New("not found")
	ErrExists    = errors.New("already exists")
	ErrInvalidID = errors.New("invalid database id")
)

// Database states. An offloaded database lives only in the backup bucket; a
// released one is owned by another node.
const (
	StateActive    = "active"
	StateOffloaded = "offloaded"
	StateReleased  = "released"
)

type Database struct {
	ID, TenantID string
	CreatedAt    time.Time
	DeletedAt    *time.Time
	PurgedAt     *time.Time
	MaxSizeBytes int64
	// UpdatedAt is the time of the last change to the row's limits or deleted state.
	UpdatedAt time.Time

	RowsReadQuota, RowsWrittenQuota, StorageBytes int64
	StorageSampledAt                              *time.Time

	State string // StateActive | StateOffloaded | StateReleased
	// LastUsedAt is nil until the database is first touched.
	LastUsedAt      *time.Time
	OwnerGeneration int64
	// Offload is where the last offload left the database's backup; nil if
	// it was never offloaded. MarkRestored clears it; SetState keeps it.
	Offload *OffloadPoint
}

// OffloadPoint is the backup an offload left: the TXID of its snapshot and
// the CRC-64 of the database file at that TXID.
type OffloadPoint struct {
	TXID     uint64
	Checksum int64
}

type Token struct {
	JTI, DatabaseID, TenantID, Access string // Access: "rw" | "ro"
	CreatedAt                         time.Time
	ExpiresAt                         *time.Time
	RevokedAt                         *time.Time
}

// Store keeps writes on a single connection (w, BEGIN IMMEDIATE) so they queue
// in Go instead of contending in SQLite's busy handler; reads use r. Backup
// states are written by states in shared transactions.
//
// dbs and toks cache rows read by GetDatabase and GetToken. They stay exact
// because the server is the only writer: every writer removes its keys.
type Store struct {
	r, w   *sql.DB
	states *stateQueue
	dbs    rowCache[Database]
	toks   rowCache[Token]
}

func Open(path string) (*Store, error) {
	dsn := func(txlock string) string {
		q := url.Values{}
		q.Add("_pragma", "busy_timeout(5000)")
		q.Add("_pragma", "journal_mode(WAL)")
		q.Add("_pragma", "synchronous(NORMAL)")
		if txlock != "" {
			q.Set("_txlock", txlock)
		}
		return (&url.URL{Scheme: "file", Opaque: (&url.URL{Path: path}).EscapedPath(), RawQuery: q.Encode()}).String()
	}
	w, err := sql.Open("sqlite", dsn("immediate"))
	if err != nil {
		return nil, err
	}
	w.SetMaxOpenConns(1)
	if err := migrate(context.Background(), w); err != nil {
		w.Close()
		return nil, fmt.Errorf("meta: migrate: %w", err)
	}
	r, err := sql.Open("sqlite", dsn(""))
	if err != nil {
		w.Close()
		return nil, err
	}
	return &Store{r: r, w: w, states: newStateQueue(w), dbs: newRowCache[Database](cacheSize), toks: newRowCache[Token](cacheSize)}, nil
}

// Close writes the queued backup states, then closes the connections.
func (s *Store) Close() error {
	s.states.close()
	return errors.Join(s.r.Close(), s.w.Close())
}

func ms(t time.Time) int64 { return t.UnixMilli() }

func msPtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixMilli()
}

func toTime(v int64) time.Time { return time.UnixMilli(v) }

func toTimePtr(v sql.NullInt64) *time.Time {
	if !v.Valid {
		return nil
	}
	t := toTime(v.Int64)
	return &t
}

func isConstraint(err error) bool {
	var se *sqlite.Error
	if errors.As(err, &se) {
		c := se.Code()
		return c == 1555 || c == 2067 // PRIMARYKEY, UNIQUE
	}
	return false
}

func (s *Store) CreateDatabase(ctx context.Context, d Database) error {
	if !ValidID(d.ID) {
		return ErrInvalidID
	}
	defer s.dbs.remove(d.ID)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx,
		`INSERT INTO databases (id, tenant_id, created_at, deleted_at, max_size_bytes, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
		d.ID, d.TenantID, ms(d.CreatedAt), msPtr(d.DeletedAt), d.MaxSizeBytes, ms(d.CreatedAt))
	if isConstraint(err) {
		return ErrExists
	}
	if err != nil {
		return err
	}
	if err := markManifestPending(ctx, tx, d.ID); err != nil {
		return err
	}
	return tx.Commit()
}

const dbCols = `id, tenant_id, created_at, deleted_at, max_size_bytes, rows_read_quota, rows_written_quota, storage_bytes, storage_sampled_at, purged_at, updated_at, state, last_used_at, owner_generation, offload_txid, offload_checksum`

func scanDatabase(r interface{ Scan(...any) error }) (Database, error) {
	var d Database
	var created, updated int64
	var deleted, sampled, purged, lastUsed, offTXID, offSum sql.NullInt64
	if err := r.Scan(&d.ID, &d.TenantID, &created, &deleted, &d.MaxSizeBytes,
		&d.RowsReadQuota, &d.RowsWrittenQuota, &d.StorageBytes, &sampled, &purged, &updated,
		&d.State, &lastUsed, &d.OwnerGeneration, &offTXID, &offSum); err != nil {
		return Database{}, err
	}
	if offTXID.Valid && offSum.Valid {
		d.Offload = &OffloadPoint{TXID: uint64(offTXID.Int64), Checksum: offSum.Int64}
	}
	d.CreatedAt = toTime(created)
	d.UpdatedAt = toTime(updated)
	d.DeletedAt = toTimePtr(deleted)
	d.StorageSampledAt = toTimePtr(sampled)
	d.PurgedAt = toTimePtr(purged)
	d.LastUsedAt = toTimePtr(lastUsed)
	return d, nil
}

func (s *Store) GetDatabase(ctx context.Context, id string) (Database, error) {
	if !ValidID(id) {
		return Database{}, ErrNotFound
	}
	if d, ok := s.dbs.get(id); ok {
		return d, nil
	}
	g := s.dbs.begin()
	d, err := getDatabase(ctx, s.r, id)
	if beforeCacheFill != nil {
		beforeCacheFill()
	}
	if err == nil {
		s.dbs.fill(id, d, g)
	}
	return d, err
}

// rowQuerier is the QueryRowContext method shared by *sql.DB and *sql.Tx.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func getDatabase(ctx context.Context, q rowQuerier, id string) (Database, error) {
	d, err := scanDatabase(q.QueryRowContext(ctx,
		`SELECT `+dbCols+` FROM databases WHERE id = ? AND deleted_at IS NULL`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Database{}, ErrNotFound
	}
	return d, err
}

func (s *Store) ListDatabases(ctx context.Context, tenantID string) ([]Database, error) {
	q := `SELECT ` + dbCols + ` FROM databases WHERE deleted_at IS NULL`
	var args []any
	if tenantID != "" {
		q += ` AND tenant_id = ?`
		args = append(args, tenantID)
	}
	q += ` ORDER BY created_at, id`
	rows, err := s.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Database
	for rows.Next() {
		d, err := scanDatabase(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// DeleteDatabase sets deleted_at of the live database id to now. It sets
// updated_at to now, or to one millisecond past the stored value if that is
// not earlier.
func (s *Store) DeleteDatabase(ctx context.Context, id string, now time.Time) error {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET deleted_at = ?, updated_at = MAX(?, updated_at + 1) WHERE id = ? AND deleted_at IS NULL`,
		ms(now), ms(now), id)
	if err := requireAffected(res, err); err != nil {
		return err
	}
	if err := markManifestPending(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit()
}

// GetDatabaseIncludingDeleted is GetDatabase without the deleted filter. It
// also returns purged databases.
func (s *Store) GetDatabaseIncludingDeleted(ctx context.Context, id string) (Database, error) {
	if !ValidID(id) {
		return Database{}, ErrNotFound
	}
	d, err := scanDatabase(s.r.QueryRowContext(ctx, `SELECT `+dbCols+` FROM databases WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Database{}, ErrNotFound
	}
	return d, err
}

// UndeleteDatabase clears deleted_at of id if it was deleted at or after
// notBefore and has not been purged. It returns ErrNotFound for an unknown or
// purged id or one deleted before notBefore, and ErrExists if id is not deleted.
// It sets updated_at to now, or to one millisecond past the stored value if
// that is not earlier, and returns the stored row.
func (s *Store) UndeleteDatabase(ctx context.Context, id string, notBefore, now time.Time) (Database, error) {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return Database{}, err
	}
	defer tx.Rollback()
	d, err := scanDatabase(tx.QueryRowContext(ctx, `SELECT `+dbCols+` FROM databases WHERE id = ? AND purged_at IS NULL`, id))
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return Database{}, ErrNotFound
	case err != nil:
		return Database{}, err
	case d.DeletedAt == nil:
		return Database{}, ErrExists
	case ms(*d.DeletedAt) < ms(notBefore):
		return Database{}, ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `UPDATE databases SET deleted_at = NULL, updated_at = MAX(?, updated_at + 1) WHERE id = ?`, ms(now), id); err != nil {
		return Database{}, err
	}
	if err := markManifestPending(ctx, tx, id); err != nil {
		return Database{}, err
	}
	if d, err = getDatabase(ctx, tx, id); err != nil {
		return Database{}, err
	}
	if err := tx.Commit(); err != nil {
		return Database{}, err
	}
	return d, nil
}

// ListPurgeable returns the ids of databases deleted before deletedBefore
// that are not yet purged, in id order.
func (s *Store) ListPurgeable(ctx context.Context, deletedBefore time.Time) ([]string, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT id FROM databases WHERE deleted_at IS NOT NULL AND deleted_at < ? AND purged_at IS NULL AND state != 'released' ORDER BY id`,
		ms(deletedBefore))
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

// SetState sets the state of database id, deleted or not.
func (s *Store) SetState(ctx context.Context, id, state string) error {
	switch state {
	case StateActive, StateOffloaded, StateReleased:
	default:
		return fmt.Errorf("meta: invalid state %q", state)
	}
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx, `UPDATE databases SET state = ? WHERE id = ?`, state, id)
	return requireAffected(res, err)
}

// MarkOffloaded sets the live, active database id to offloaded, records p
// and flags its manifest pending, so the manifest is rewritten with p. It
// returns ErrNotFound when id is unknown, deleted, purged or not active.
func (s *Store) MarkOffloaded(ctx context.Context, id string, p OffloadPoint) error {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET state = 'offloaded', offload_txid = ?, offload_checksum = ?
		WHERE id = ? AND state = 'active' AND deleted_at IS NULL AND purged_at IS NULL`,
		int64(p.TXID), p.Checksum, id)
	if err := requireAffected(res, err); err != nil {
		return err
	}
	if err := markManifestPending(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkRestored sets the offloaded database id back to active once its file
// is restored, clears its offload point, so a stale point can never verify a
// later restore, and flags its manifest pending. A deleted row qualifies: it
// becomes a deleted active row with local files, like any deleted database.
// It returns ErrNotFound when id is unknown, purged or not offloaded.
func (s *Store) MarkRestored(ctx context.Context, id string) error {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET state = 'active', offload_txid = NULL, offload_checksum = NULL
		WHERE id = ? AND state = 'offloaded' AND purged_at IS NULL`, id)
	if err := requireAffected(res, err); err != nil {
		return err
	}
	if err := markManifestPending(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit()
}

// TouchLastUsed moves last_used_at of id forward to t. It never moves it
// backward and ignores an unknown id.
func (s *Store) TouchLastUsed(ctx context.Context, id string, t time.Time) error {
	return s.TouchLastUsedMany(ctx, map[string]time.Time{id: t})
}

// TouchLastUsedMany applies TouchLastUsed for every entry in one transaction.
func (s *Store) TouchLastUsedMany(ctx context.Context, touches map[string]time.Time) error {
	if len(touches) == 0 {
		return nil
	}
	for id := range touches {
		defer s.dbs.remove(id)
	}
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx,
		`UPDATE databases SET last_used_at = MAX(COALESCE(last_used_at, 0), ?) WHERE id = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for id, t := range touches {
		if _, err := stmt.ExecContext(ctx, ms(t), id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListOffloadCandidates returns up to limit ids of live active databases
// whose last use, or creation if never used, is before idleBefore, oldest first.
func (s *Store) ListOffloadCandidates(ctx context.Context, idleBefore time.Time, limit int) ([]string, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT id FROM databases WHERE deleted_at IS NULL AND state = 'active' AND COALESCE(last_used_at, created_at) < ?
		ORDER BY COALESCE(last_used_at, created_at), id LIMIT ?`,
		ms(idleBefore), limit)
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

// CountOwned returns the number of live databases this node owns, active or
// offloaded, and the number of those offloaded. Released rows are owned by
// another node and deleted rows are not counted.
func (s *Store) CountOwned(ctx context.Context) (owned, offloaded int, err error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT state, COUNT(*) FROM databases WHERE deleted_at IS NULL AND state IN ('active', 'offloaded') GROUP BY state`)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			return 0, 0, err
		}
		owned += n
		if state == StateOffloaded {
			offloaded = n
		}
	}
	return owned, offloaded, rows.Err()
}

// MarkPurged records that the files and backups of deleted database id are gone.
func (s *Store) MarkPurged(ctx context.Context, id string, now time.Time) error {
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx,
		`UPDATE databases SET purged_at = ? WHERE id = ? AND deleted_at IS NOT NULL AND purged_at IS NULL`, ms(now), id)
	return requireAffected(res, err)
}

func requireAffected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) CreateToken(ctx context.Context, t Token) error {
	defer s.toks.remove(t.JTI)
	_, err := s.w.ExecContext(ctx,
		`INSERT INTO tokens (jti, database_id, tenant_id, access, created_at, expires_at, revoked_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		t.JTI, t.DatabaseID, t.TenantID, t.Access, ms(t.CreatedAt), msPtr(t.ExpiresAt), msPtr(t.RevokedAt))
	if isConstraint(err) {
		return ErrExists
	}
	return err
}

func (s *Store) GetToken(ctx context.Context, jti string) (Token, error) {
	if t, ok := s.toks.get(jti); ok {
		return t, nil
	}
	g := s.toks.begin()
	t, err := s.queryToken(ctx, jti)
	if beforeCacheFill != nil {
		beforeCacheFill()
	}
	if err == nil {
		s.toks.fill(jti, t, g)
	}
	return t, err
}

func (s *Store) queryToken(ctx context.Context, jti string) (Token, error) {
	var t Token
	var created int64
	var exp, rev sql.NullInt64
	err := s.r.QueryRowContext(ctx,
		`SELECT jti, database_id, tenant_id, access, created_at, expires_at, revoked_at FROM tokens WHERE jti = ?`, jti).
		Scan(&t.JTI, &t.DatabaseID, &t.TenantID, &t.Access, &created, &exp, &rev)
	if errors.Is(err, sql.ErrNoRows) {
		return Token{}, ErrNotFound
	}
	if err != nil {
		return Token{}, err
	}
	t.CreatedAt = toTime(created)
	t.ExpiresAt = toTimePtr(exp)
	t.RevokedAt = toTimePtr(rev)
	return t, nil
}

func (s *Store) RevokeToken(ctx context.Context, jti string, now time.Time) error {
	defer s.toks.remove(jti)
	res, err := s.w.ExecContext(ctx, `UPDATE tokens SET revoked_at = ? WHERE jti = ?`, ms(now), jti)
	return requireAffected(res, err)
}

// ListAllDatabases returns every database row, deleted and purged ones
// included, in id order.
func (s *Store) ListAllDatabases(ctx context.Context) ([]Database, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+dbCols+` FROM databases ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Database
	for rows.Next() {
		d, err := scanDatabase(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// InsertRecovered inserts d with its limits unless a row with its id exists.
// It reports whether it inserted.
func (s *Store) InsertRecovered(ctx context.Context, d Database) (bool, error) {
	if !ValidID(d.ID) {
		return false, ErrInvalidID
	}
	defer s.dbs.remove(d.ID)
	res, err := s.w.ExecContext(ctx,
		`INSERT OR IGNORE INTO databases (id, tenant_id, created_at, deleted_at, max_size_bytes, rows_read_quota, rows_written_quota, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		d.ID, d.TenantID, ms(d.CreatedAt), msPtr(d.DeletedAt), d.MaxSizeBytes, d.RowsReadQuota, d.RowsWrittenQuota, ms(d.UpdatedAt))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// ApplyManifest overwrites the limits, deleted state and updated_at of the
// row d.ID with those of d, if the row is not purged and its updated_at is
// older than d.UpdatedAt. It reports whether it changed the row.
func (s *Store) ApplyManifest(ctx context.Context, d Database) (bool, error) {
	defer s.dbs.remove(d.ID)
	res, err := s.w.ExecContext(ctx,
		`UPDATE databases SET max_size_bytes = ?, rows_read_quota = ?, rows_written_quota = ?, deleted_at = ?, updated_at = ?
		WHERE id = ? AND purged_at IS NULL AND updated_at < ?`,
		d.MaxSizeBytes, d.RowsReadQuota, d.RowsWrittenQuota, msPtr(d.DeletedAt), ms(d.UpdatedAt),
		d.ID, ms(d.UpdatedAt))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// SnapshotTo writes a consistent copy of the store to path with VACUUM INTO.
// path must not exist.
func (s *Store) SnapshotTo(ctx context.Context, path string) error {
	_, err := s.r.ExecContext(ctx, `VACUUM INTO ?`, path)
	return err
}
