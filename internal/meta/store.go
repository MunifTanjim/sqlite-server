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
	// ErrChanged is returned by MarkReleased when the row or its tokens
	// changed after the caller read the manifest generation.
	ErrChanged = errors.New("changed")
	// ErrReleased is returned by DeleteDatabase for a released database,
	// which another node owns.
	ErrReleased = errors.New("database is released")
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
	LastUsedAt *time.Time
	// OwnerGeneration is the generation of the ownership record this node
	// holds for the database; zero without backups or for a database created
	// before ownership records.
	OwnerGeneration int64
	// Offload is where the last offload left the database's backup; nil if
	// it was never offloaded. MarkRestored clears it; SetState keeps it. A
	// released row holds the point it was released at here.
	Offload *OffloadPoint
	// OwnedElsewhere is set on a released row that became a tombstone
	// because its ownership record named another node, or was gone, not by
	// a release.
	OwnedElsewhere bool
	// OwnerAbsent is set, with OwnedElsewhere, on a tombstone whose
	// ownership record (and manifest) was gone; its local files are kept.
	OwnerAbsent bool
	// TombstoneOfRelease is set by MarkTombstone on a tombstone made of a
	// row that was already released: see RestoreAbsentTombstone.
	TombstoneOfRelease bool
	// PurgeStartedAt is set by MarkPurging before a purge deletes the
	// backup, and stays until the row is purged; nil otherwise.
	PurgeStartedAt *time.Time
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

// OpenReadOnly opens the meta database at path for reads only, without
// migrating it, for a copy of another node's meta database. The file must not
// change while it is open. Writes through the returned store fail, and
// queries that need columns newer than the file's schema fail too;
// ListUsageRows works on any schema since the usage table was added.
func OpenReadOnly(path string) (*Store, error) {
	q := url.Values{}
	q.Set("mode", "ro")
	q.Set("immutable", "1")
	dsn := (&url.URL{Scheme: "file", Opaque: (&url.URL{Path: path}).EscapedPath(), RawQuery: q.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{r: db, w: db, dbs: newRowCache[Database](cacheSize), toks: newRowCache[Token](cacheSize)}, nil
}

// Close writes the queued backup states, then closes the connections.
func (s *Store) Close() error {
	if s.states == nil { // OpenReadOnly
		return s.r.Close()
	}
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
		`INSERT INTO databases (id, tenant_id, created_at, deleted_at, max_size_bytes, updated_at, owner_generation) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		d.ID, d.TenantID, ms(d.CreatedAt), msPtr(d.DeletedAt), d.MaxSizeBytes, ms(d.CreatedAt), d.OwnerGeneration)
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

const dbCols = `id, tenant_id, created_at, deleted_at, max_size_bytes, rows_read_quota, rows_written_quota, storage_bytes, storage_sampled_at, purged_at, updated_at, state, last_used_at, owner_generation, offload_txid, offload_checksum, owned_elsewhere, purge_started_at, owner_absent, tombstone_of_release`

func scanDatabase(r interface{ Scan(...any) error }) (Database, error) {
	var d Database
	var created, updated int64
	var deleted, sampled, purged, lastUsed, offTXID, offSum, purging sql.NullInt64
	if err := r.Scan(&d.ID, &d.TenantID, &created, &deleted, &d.MaxSizeBytes,
		&d.RowsReadQuota, &d.RowsWrittenQuota, &d.StorageBytes, &sampled, &purged, &updated,
		&d.State, &lastUsed, &d.OwnerGeneration, &offTXID, &offSum, &d.OwnedElsewhere, &purging, &d.OwnerAbsent, &d.TombstoneOfRelease); err != nil {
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
	d.PurgeStartedAt = toTimePtr(purging)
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

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// queryStrings runs query, which selects one text column, and returns the
// values in row order.
func queryStrings(ctx context.Context, q querier, query string, args ...any) ([]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var vals []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		vals = append(vals, v)
	}
	return vals, rows.Err()
}

// tokenJTIs returns the jti of every token row of database id.
func tokenJTIs(ctx context.Context, q querier, id string) ([]string, error) {
	return queryStrings(ctx, q, `SELECT jti FROM tokens WHERE database_id = ?`, id)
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
// not earlier. It returns ErrReleased, changing nothing, for a released
// database: it is another node's, and a deleted tombstone would answer as
// unknown instead of elsewhere.
func (s *Store) DeleteDatabase(ctx context.Context, id string, now time.Time) error {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET deleted_at = ?, updated_at = MAX(?, updated_at + 1) WHERE id = ? AND deleted_at IS NULL AND state != 'released'`,
		ms(now), ms(now), id)
	if err := requireAffected(res, err); errors.Is(err, ErrNotFound) {
		var state string
		serr := tx.QueryRowContext(ctx, `SELECT state FROM databases WHERE id = ? AND deleted_at IS NULL`, id).Scan(&state)
		if serr == nil && state == StateReleased {
			return ErrReleased
		}
		return err
	} else if err != nil {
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
	return queryStrings(ctx, s.r,
		`SELECT id FROM databases WHERE deleted_at IS NOT NULL AND deleted_at < ? AND purged_at IS NULL AND state != 'released' ORDER BY id`,
		ms(deletedBefore))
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

// MarkReleased sets the live active or offloaded database id to released,
// records p (nil clears it) as its release point and clears its manifest
// flag, since the caller has just written the release manifest. It does so
// only if the manifest generation is still gen, as read by ManifestPending
// before the manifest was built; otherwise it returns ErrChanged and changes
// nothing. It returns ErrNotFound when id is unknown, deleted, purged or
// already released.
func (s *Store) MarkReleased(ctx context.Context, id string, p *OffloadPoint, gen int64) error {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var cur int64
	err = tx.QueryRowContext(ctx, `SELECT manifest_gen FROM backups WHERE database_id = ?`, id).Scan(&cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if cur != gen {
		return ErrChanged
	}
	txid, sum := pointArgs(p)
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET state = 'released', offload_txid = ?, offload_checksum = ?, owned_elsewhere = 0, owner_absent = 0, tombstone_of_release = 0
		WHERE id = ? AND state IN ('active', 'offloaded') AND deleted_at IS NULL AND purged_at IS NULL`,
		txid, sum, id)
	if err := requireAffected(res, err); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE backups SET manifest_pending = 0 WHERE database_id = ?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkTombstone turns database id, deleted or not, into a released
// tombstone without a release point. ownedElsewhere records that its
// ownership record names another node, so this node never writes that record.
// ownerAbsent records instead that the ownership record is gone although the
// database was created with one; the row is then marked owned elsewhere too,
// and its local files are kept. A row that was released already is marked
// TombstoneOfRelease. It returns ErrNotFound for an unknown id.
func (s *Store) MarkTombstone(ctx context.Context, id string, ownedElsewhere, ownerAbsent bool) error {
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx,
		`UPDATE databases SET tombstone_of_release = (state = 'released'), state = 'released', offload_txid = NULL, offload_checksum = NULL,
		owned_elsewhere = ?, owner_absent = ? WHERE id = ?`,
		ownedElsewhere || ownerAbsent, ownerAbsent, id)
	return requireAffected(res, err)
}

// RestoreAbsentTombstone puts the tombstone for a gone record id (see
// MarkTombstone), at owner generation gen, back once its ownership record
// names this node again at gen: to state active or offloaded for a
// tombstone of an owned row, with its manifest flagged pending, or to
// released for a TombstoneOfRelease, so a retried release finishes it. It
// records p (nil clears it) as the offload or release point and clears the
// owned elsewhere, owner absent and tombstone of release flags. It returns
// ErrNotFound when id is unknown, purged, not such a tombstone, at another
// generation, or when state does not fit the tombstone.
func (s *Store) RestoreAbsentTombstone(ctx context.Context, id string, gen int64, state string, p *OffloadPoint) error {
	switch state {
	case StateActive, StateOffloaded, StateReleased:
	default:
		return fmt.Errorf("meta: invalid state %q for a restored tombstone", state)
	}
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	txid, sum := pointArgs(p)
	res, err := tx.ExecContext(ctx,
		`UPDATE databases SET state = ?, offload_txid = ?, offload_checksum = ?, owned_elsewhere = 0, owner_absent = 0, tombstone_of_release = 0
		WHERE id = ? AND state = 'released' AND owner_absent = 1 AND purged_at IS NULL AND owner_generation = ?
		AND tombstone_of_release = ?`, state, txid, sum, id, gen, state == StateReleased)
	if err := requireAffected(res, err); err != nil {
		return err
	}
	if state != StateReleased {
		if err := markManifestPending(ctx, tx, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RemoveDatabase deletes the row of database id with its tokens and usage
// rows, for a create that failed after the row was inserted. Its backup
// state is left to DeleteBackupState, which orders the delete after queued
// saves. A missing row is not an error.
func (s *Store) RemoveDatabase(ctx context.Context, id string) error {
	defer s.dbs.remove(id)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	jtis, err := tokenJTIs(ctx, tx, id)
	if err != nil {
		return err
	}
	defer s.toks.remove(jtis...)
	for _, q := range []string{
		`DELETE FROM tokens WHERE database_id = ?`,
		`DELETE FROM usage WHERE database_id = ?`,
		`DELETE FROM databases WHERE id = ?`,
	} {
		if _, err := tx.ExecContext(ctx, q, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// MarkRecoveredOffloaded sets database id, deleted or not, to offloaded
// with no offload point, for a recover: the node it was recovered from may
// have shipped writes after the point was recorded. It returns ErrNotFound
// when id is unknown, purged or released.
func (s *Store) MarkRecoveredOffloaded(ctx context.Context, id string) error {
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx,
		`UPDATE databases SET state = 'offloaded', offload_txid = NULL, offload_checksum = NULL
		WHERE id = ? AND purged_at IS NULL AND state != 'released'`, id)
	return requireAffected(res, err)
}

// MergeTokens adds to database dbID the tokens of toks it lacks and the
// revocations of toks it lacks, without removing or un-revoking any token.
// A jti held by another database is left as it is. It does not flag the
// manifest, which toks came from.
func (s *Store) MergeTokens(ctx context.Context, dbID string, toks []Token) error {
	if len(toks) == 0 {
		return nil
	}
	jtis := make([]string, 0, len(toks))
	for _, t := range toks {
		jtis = append(jtis, t.JTI)
	}
	defer s.toks.remove(jtis...)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, t := range toks {
		if _, err := tx.ExecContext(ctx,
			`INSERT OR IGNORE INTO tokens (jti, database_id, tenant_id, access, created_at, expires_at, revoked_at) VALUES (?, ?, '', ?, ?, ?, ?)`,
			t.JTI, dbID, t.Access, ms(t.CreatedAt), msPtr(t.ExpiresAt), msPtr(t.RevokedAt)); err != nil {
			return err
		}
		if t.RevokedAt != nil {
			if _, err := tx.ExecContext(ctx,
				`UPDATE tokens SET revoked_at = ? WHERE jti = ? AND database_id = ? AND revoked_at IS NULL`,
				ms(*t.RevokedAt), t.JTI, dbID); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// SetOwnerGeneration records that this node holds generation gen of the
// ownership record of database id, deleted or not. It returns ErrNotFound for
// an unknown id.
func (s *Store) SetOwnerGeneration(ctx context.Context, id string, gen int64) error {
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx, `UPDATE databases SET owner_generation = ? WHERE id = ?`, gen, id)
	return requireAffected(res, err)
}

// Adopt records database d, adopted from the bucket, as offloaded: it inserts
// the row, or replaces whatever row id has (a tombstone of a database this
// node gave away, say), with d's limits, deleted state, owner generation and
// offload point (nil for none). It replaces the database's tokens with toks
// and its usage rows with usage, clears its local storage sample and
// owned_elsewhere, and flags its manifest pending, all in one transaction.
// The DatabaseID and TenantID of toks are taken from d.
func (s *Store) Adopt(ctx context.Context, d Database, toks []Token, usage []Usage) error {
	if !ValidID(d.ID) {
		return ErrInvalidID
	}
	defer s.dbs.remove(d.ID)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	txid, sum := pointArgs(d.Offload)
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO databases (id, tenant_id, created_at, deleted_at, max_size_bytes, rows_read_quota, rows_written_quota,
			storage_bytes, storage_sampled_at, purged_at, updated_at, state, last_used_at, owner_generation,
			offload_txid, offload_checksum, owned_elsewhere)
		VALUES (?, ?, ?, ?, ?, ?, ?, 0, NULL, NULL, ?, 'offloaded', NULL, ?, ?, ?, 0)
		ON CONFLICT(id) DO UPDATE SET tenant_id = excluded.tenant_id, created_at = excluded.created_at,
			deleted_at = excluded.deleted_at, max_size_bytes = excluded.max_size_bytes,
			rows_read_quota = excluded.rows_read_quota, rows_written_quota = excluded.rows_written_quota,
			storage_bytes = 0, storage_sampled_at = NULL, purged_at = NULL, updated_at = excluded.updated_at,
			state = 'offloaded', last_used_at = NULL, owner_generation = excluded.owner_generation,
			offload_txid = excluded.offload_txid, offload_checksum = excluded.offload_checksum, owned_elsewhere = 0,
			purge_started_at = NULL, owner_absent = 0, tombstone_of_release = 0`,
		d.ID, d.TenantID, ms(d.CreatedAt), msPtr(d.DeletedAt), d.MaxSizeBytes, d.RowsReadQuota, d.RowsWrittenQuota,
		ms(d.UpdatedAt), d.OwnerGeneration, txid, sum); err != nil {
		return err
	}
	// Every token row of id, old and new, leaves the token cache.
	jtis, err := tokenJTIs(ctx, tx, d.ID)
	if err != nil {
		return err
	}
	for _, t := range toks {
		jtis = append(jtis, t.JTI)
	}
	defer s.toks.remove(jtis...)
	if _, err := tx.ExecContext(ctx, `DELETE FROM tokens WHERE database_id = ?`, d.ID); err != nil {
		return err
	}
	for _, t := range toks {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO tokens (jti, database_id, tenant_id, access, created_at, expires_at, revoked_at) VALUES (?, ?, '', ?, ?, ?, ?)`,
			t.JTI, d.ID, t.Access, ms(t.CreatedAt), msPtr(t.ExpiresAt), msPtr(t.RevokedAt))
		if isConstraint(err) {
			return fmt.Errorf("meta: token %s belongs to another database: %w", t.JTI, ErrExists)
		}
		if err != nil {
			return err
		}
	}
	if err := s.InsertUsageRows(ctx, tx, d.ID, d.TenantID, usage); err != nil {
		return err
	}
	if err := markManifestPending(ctx, tx, d.ID); err != nil {
		return err
	}
	return tx.Commit()
}

// pointArgs returns the column values of p; NULLs for nil.
func pointArgs(p *OffloadPoint) (txid, sum any) {
	if p == nil {
		return nil, nil
	}
	return int64(p.TXID), p.Checksum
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
	return queryStrings(ctx, s.r,
		`SELECT id FROM databases WHERE deleted_at IS NULL AND state = 'active' AND COALESCE(last_used_at, created_at) < ?
		ORDER BY COALESCE(last_used_at, created_at), id LIMIT ?`,
		ms(idleBefore), limit)
}

// ListUnpurged returns the ids of databases that are not purged, deleted or
// not, in any state, in id order.
func (s *Store) ListUnpurged(ctx context.Context) ([]string, error) {
	return queryStrings(ctx, s.r, `SELECT id FROM databases WHERE purged_at IS NULL ORDER BY id`)
}

// HasOwnedDatabases reports whether any row, in any state, was created or
// adopted with an ownership record (owner_generation 1 or more).
func (s *Store) HasOwnedDatabases(ctx context.Context) (bool, error) {
	var ok bool
	err := s.r.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM databases WHERE owner_generation >= 1)`).Scan(&ok)
	return ok, err
}

// NodeCounts is the number of live databases in each ownership state.
type NodeCounts struct {
	// Owned is the databases this node owns, active or offloaded.
	Owned int
	// Offloaded is the owned databases that live only in the bucket.
	Offloaded int
	// Released is the databases handed to another node.
	Released int
}

// CountNodeDatabases counts live databases by ownership. Released rows are
// owned by another node, so they are not in Owned; deleted rows are not
// counted at all.
func (s *Store) CountNodeDatabases(ctx context.Context) (NodeCounts, error) {
	var c NodeCounts
	rows, err := s.r.QueryContext(ctx,
		`SELECT state, COUNT(*) FROM databases WHERE deleted_at IS NULL AND state IN ('active', 'offloaded', 'released') GROUP BY state`)
	if err != nil {
		return c, err
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			return c, err
		}
		switch state {
		case StateReleased:
			c.Released = n
			continue
		case StateOffloaded:
			c.Offloaded = n
		}
		c.Owned += n
	}
	return c, rows.Err()
}

// MarkPurging records that a purge of deleted database id is about to
// delete its backup, unless one already started. It returns ErrNotFound when
// id is unknown, not deleted or purged.
func (s *Store) MarkPurging(ctx context.Context, id string, now time.Time) error {
	defer s.dbs.remove(id)
	res, err := s.w.ExecContext(ctx,
		`UPDATE databases SET purge_started_at = COALESCE(purge_started_at, ?) WHERE id = ? AND deleted_at IS NOT NULL AND purged_at IS NULL`, ms(now), id)
	return requireAffected(res, err)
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

// CreateToken records t and flags the manifest of its database pending, since
// the manifest lists the database's tokens.
func (s *Store) CreateToken(ctx context.Context, t Token) error {
	defer s.toks.remove(t.JTI)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx,
		`INSERT INTO tokens (jti, database_id, tenant_id, access, created_at, expires_at, revoked_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		t.JTI, t.DatabaseID, t.TenantID, t.Access, ms(t.CreatedAt), msPtr(t.ExpiresAt), msPtr(t.RevokedAt))
	if isConstraint(err) {
		return ErrExists
	}
	if err != nil {
		return err
	}
	if t.DatabaseID != "" {
		if err := markManifestPending(ctx, tx, t.DatabaseID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteToken removes the token jti and flags the manifest of its database
// pending. It returns ErrNotFound for an unknown jti.
func (s *Store) DeleteToken(ctx context.Context, jti string) error {
	return s.changeToken(ctx, jti, `DELETE FROM tokens WHERE jti = ?`, jti)
}

// changeToken runs query, which changes the token jti, and flags the
// manifest of the token's database pending in the same transaction.
func (s *Store) changeToken(ctx context.Context, jti, query string, args ...any) error {
	defer s.toks.remove(jti)
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var dbID string
	err = tx.QueryRowContext(ctx, `SELECT database_id FROM tokens WHERE jti = ?`, jti).Scan(&dbID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return err
	}
	if dbID != "" {
		if err := markManifestPending(ctx, tx, dbID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListTokens returns every token of database dbID, revoked and expired ones
// included, by creation time then jti.
func (s *Store) ListTokens(ctx context.Context, dbID string) ([]Token, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT `+tokenCols+` FROM tokens WHERE database_id = ? ORDER BY created_at, jti`, dbID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Token
	for rows.Next() {
		t, err := scanToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

const tokenCols = `jti, database_id, tenant_id, access, created_at, expires_at, revoked_at`

func scanToken(r interface{ Scan(...any) error }) (Token, error) {
	var t Token
	var created int64
	var exp, rev sql.NullInt64
	if err := r.Scan(&t.JTI, &t.DatabaseID, &t.TenantID, &t.Access, &created, &exp, &rev); err != nil {
		return Token{}, err
	}
	t.CreatedAt = toTime(created)
	t.ExpiresAt = toTimePtr(exp)
	t.RevokedAt = toTimePtr(rev)
	return t, nil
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
	t, err := scanToken(s.r.QueryRowContext(ctx, `SELECT `+tokenCols+` FROM tokens WHERE jti = ?`, jti))
	if errors.Is(err, sql.ErrNoRows) {
		return Token{}, ErrNotFound
	}
	return t, err
}

// RevokeToken sets revoked_at of the token jti and flags the manifest of its
// database pending. It returns ErrNotFound for an unknown jti.
func (s *Store) RevokeToken(ctx context.Context, jti string, now time.Time) error {
	return s.changeToken(ctx, jti, `UPDATE tokens SET revoked_at = ? WHERE jti = ?`, ms(now), jti)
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
