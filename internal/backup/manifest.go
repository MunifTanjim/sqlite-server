package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// manifestTimeout bounds each manifest write.
var manifestTimeout = 10 * time.Second

// sweepProgressInterval is the least time between two progress lines of one
// sweep. The first sweep after an upgrade can take tens of minutes.
var sweepProgressInterval = time.Minute

// SetManifestTimeout changes manifestTimeout and returns a function that
// restores it. It is for tests only and is not safe for concurrent use.
func SetManifestTimeout(d time.Duration) (restore func()) {
	old := manifestTimeout
	manifestTimeout = d
	return func() { manifestTimeout = old }
}

// Manifest describes a database in its backup, so the meta database can be
// rebuilt from the bucket alone, and another node can adopt the database with
// its tokens. DeletedAt is nil for a live database.
type Manifest struct {
	ID               string     `json:"id"`
	TenantID         string     `json:"tenant_id"`
	MaxSizeBytes     int64      `json:"max_size_bytes"`
	RowsReadQuota    int64      `json:"rows_read_quota"`
	RowsWrittenQuota int64      `json:"rows_written_quota"`
	CreatedAt        time.Time  `json:"created_at"`
	DeletedAt        *time.Time `json:"deleted_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	// OffloadTXID and OffloadChecksum are the offload point of an offloaded
	// database: the TXID of the snapshot its offload wrote and the CRC-64 of
	// the database at that TXID. Both are absent otherwise.
	OffloadTXID     uint64 `json:"offload_txid,omitempty"`
	OffloadChecksum *int64 `json:"offload_checksum,omitempty"`
	// Tokens is every token of the database, revoked and expired ones
	// included, so a revocation survives a move to another node. Manifests
	// written before tokens were recorded have none.
	Tokens []ManifestToken `json:"tokens"`
	// Usage is every usage row of the database, all months. Only the
	// manifest a release writes carries it; others omit it.
	Usage []ManifestUsage `json:"usage,omitempty"`
}

// ManifestToken is a token record in a manifest. Database tokens carry no
// tenant.
type ManifestToken struct {
	JTI       string     `json:"jti"`
	Access    string     `json:"access"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at"`
	RevokedAt *time.Time `json:"revoked_at"`
}

// ManifestUsage is one month's usage row of a database in a manifest.
type ManifestUsage struct {
	Month            string `json:"month"`
	RowsRead         uint64 `json:"rows_read"`
	RowsWritten      uint64 `json:"rows_written"`
	QuotaRowsRead    uint64 `json:"quota_rows_read"`
	QuotaRowsWritten uint64 `json:"quota_rows_written"`
	Active           bool   `json:"active"`
}

// ManifestOf returns the manifest of a meta database row with its tokens and
// usage rows; nil usage omits usage. Its times are in UTC, truncated to the
// millisecond like the meta database stores them.
func ManifestOf(d meta.Database, tokens []meta.Token, usage []meta.Usage) Manifest {
	m := Manifest{
		ID:               d.ID,
		TenantID:         d.TenantID,
		MaxSizeBytes:     d.MaxSizeBytes,
		RowsReadQuota:    d.RowsReadQuota,
		RowsWrittenQuota: d.RowsWrittenQuota,
		CreatedAt:        manifestTime(d.CreatedAt),
		DeletedAt:        manifestTimePtr(d.DeletedAt),
		UpdatedAt:        manifestTime(d.UpdatedAt),
		Tokens:           make([]ManifestToken, 0, len(tokens)),
	}
	if d.State == meta.StateOffloaded && d.Offload != nil {
		sum := d.Offload.Checksum
		m.OffloadTXID, m.OffloadChecksum = d.Offload.TXID, &sum
	}
	for _, t := range tokens {
		m.Tokens = append(m.Tokens, ManifestToken{
			JTI:       t.JTI,
			Access:    t.Access,
			CreatedAt: manifestTime(t.CreatedAt),
			ExpiresAt: manifestTimePtr(t.ExpiresAt),
			RevokedAt: manifestTimePtr(t.RevokedAt),
		})
	}
	for _, u := range usage {
		m.Usage = append(m.Usage, ManifestUsage{
			Month:            u.Month,
			RowsRead:         u.RowsRead,
			RowsWritten:      u.RowsWritten,
			QuotaRowsRead:    u.QuotaRowsRead,
			QuotaRowsWritten: u.QuotaRowsWritten,
			Active:           u.Active,
		})
	}
	return m
}

func manifestTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := manifestTime(*t)
	return &v
}

func manifestTime(t time.Time) time.Time { return t.Truncate(time.Millisecond).UTC() }

func writeManifest(ctx context.Context, st Store, m Manifest) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return st.Put(ctx, ManifestKey(m.ID), bytes.NewReader(b))
}

// writeManifestOf writes the manifest of the current meta row of id, with
// its tokens, and with its usage rows when withUsage is set. It returns the
// zero time, with nothing written, when the row does not exist or is purged;
// otherwise it returns the updated_at of the row it wrote. It also returns
// the generation of the manifest flag read before the row, for
// ClearManifestPending. After the write it checks the row and the flag: if a
// change landed in between, the stored manifest may be older than the meta
// database, so it writes once more. Callers log failures.
func writeManifestOf(ctx context.Context, st Store, ms *meta.Store, id string, withUsage bool) (written time.Time, gen int64, err error) {
	for attempt := 0; attempt < 2; attempt++ {
		_, g, err := ms.ManifestPending(ctx, id)
		if err != nil {
			return time.Time{}, 0, fmt.Errorf("read manifest pending: %w", err)
		}
		d, err := manifestRow(ctx, ms, id)
		if err != nil {
			return time.Time{}, 0, err
		}
		if d == nil || d.PurgedAt != nil {
			return time.Time{}, g, nil
		}
		if attempt > 0 && g == gen && d.UpdatedAt.Equal(written) {
			return written, gen, nil
		}
		m, err := manifestFor(ctx, ms, *d, withUsage)
		if err != nil {
			return time.Time{}, 0, err
		}
		if err := putManifest(ctx, st, m); err != nil {
			return time.Time{}, 0, err
		}
		written, gen = d.UpdatedAt, g
	}
	return written, gen, nil
}

// manifestRow reads the row of id, or returns nil when it does not exist.
func manifestRow(ctx context.Context, ms *meta.Store, id string) (*meta.Database, error) {
	ctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	defer cancel()
	d, err := ms.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("read database row: %w", err)
	}
	return &d, nil
}

// manifestFor returns the manifest of row d with its tokens, and with its
// usage rows when withUsage is set.
func manifestFor(ctx context.Context, ms *meta.Store, d meta.Database, withUsage bool) (Manifest, error) {
	ctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	defer cancel()
	tokens, err := ms.ListTokens(ctx, d.ID)
	if err != nil {
		return Manifest{}, fmt.Errorf("read tokens: %w", err)
	}
	var usage []meta.Usage
	if withUsage {
		if usage, err = ms.ListUsageRows(ctx, d.ID); err != nil {
			return Manifest{}, fmt.Errorf("read usage: %w", err)
		}
	}
	return ManifestOf(d, tokens, usage), nil
}

func putManifest(ctx context.Context, st Store, m Manifest) error {
	ctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	defer cancel()
	return writeManifest(ctx, st, m)
}

// WriteManifestOf writes the manifest of the current meta row of id, with its
// tokens but not its usage, and clears its pending flag for the version
// written. It holds the id lock throughout, so writes for one id cannot land
// out of order and cannot follow Purge; a write that finds the flag set again
// meanwhile leaves it set, so the next write carries the change. The wait for
// the lock is bounded by manifestTimeout. It uploads nothing when the flag is
// not set, or when the row does not exist or is purged.
func (s *Service) WriteManifestOf(ctx context.Context, id string) error {
	return s.writeManifestLocked(ctx, id, false)
}

// WriteManifestWithUsage is WriteManifestOf that writes even when the flag is
// not set and includes every usage row of the database, as a release needs.
func (s *Service) WriteManifestWithUsage(ctx context.Context, id string) error {
	return s.writeManifestOpts(ctx, id, true, true)
}

// writeManifestLocked is WriteManifestOf; with force set it writes the
// manifest even when the pending flag is not set.
func (s *Service) writeManifestLocked(ctx context.Context, id string, force bool) error {
	return s.writeManifestOpts(ctx, id, force, false)
}

func (s *Service) writeManifestOpts(ctx context.Context, id string, force, withUsage bool) error {
	lctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	unlock, err := s.locks.lock(lctx, id)
	cancel()
	if err != nil {
		return fmt.Errorf("wait for manifest lock: %w", err)
	}
	defer unlock()
	if !force {
		pending, _, err := s.o.Meta.ManifestPending(ctx, id)
		if err != nil {
			return fmt.Errorf("read manifest pending: %w", err)
		}
		if !pending {
			return nil
		}
	}
	// writeManifestOf reads the generation before the row and tokens, so a
	// change that commits after that read makes the clear below a no-op.
	written, gen, err := writeManifestOf(ctx, s.o.Store, s.o.Meta, id, withUsage)
	if err != nil {
		return err
	}
	if err := s.o.Meta.ClearManifestPending(ctx, id, written, gen); err != nil {
		return fmt.Errorf("clear manifest pending: %w", err)
	}
	return nil
}

// SweepManifests writes the pending manifests of databases, whether
// open or not, once now and then every interval, until ctx is done.
func (s *Service) SweepManifests(ctx context.Context, interval time.Duration) {
	s.sweepManifests(ctx)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sweepManifests(ctx)
		}
	}
}

func (s *Service) sweepManifests(ctx context.Context) {
	ids, err := s.o.Meta.ListManifestPending(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("backup: list pending manifests", "error", err)
		}
		return
	}
	var failed, written int
	defer func() { s.pendingManifests.Store(int64(len(ids) - written)) }()
	var firstErr error
	lastLog := time.Now()
	for i, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if err := s.WriteManifestOf(ctx, id); err == nil {
			written++
		} else {
			failed++
			if firstErr == nil {
				firstErr = err
			}
		}
		if time.Since(lastLog) >= sweepProgressInterval {
			lastLog = time.Now()
			slog.Info("backup: manifest sweep progress", "done", i+1, "failed", failed, "total", len(ids))
		}
	}
	if failed > 0 {
		slog.Error("backup: manifest sweep failed", "failed", failed, "pending", len(ids), "first_error", firstErr)
	}
}

// PendingManifests returns the number of manifests the last sweep left
// pending: the ones that failed, or that it did not reach.
func (s *Service) PendingManifests() int { return int(s.pendingManifests.Load()) }

// ReadManifests returns the manifest of every database in st, in id order.
func ReadManifests(ctx context.Context, st Store) ([]Manifest, error) {
	ids, err := st.ListDirs(ctx, "dbs/")
	if err != nil {
		return nil, err
	}
	var out []Manifest
	for _, id := range ids {
		key := ManifestKey(id)
		rc, err := st.Get(ctx, key)
		if errors.Is(err, ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read manifest %s: %w", key, err)
		}
		var m Manifest
		err = json.NewDecoder(rc).Decode(&m)
		if _, cerr := io.Copy(io.Discard, rc); err == nil {
			err = cerr
		}
		rc.Close()
		if err != nil {
			return nil, fmt.Errorf("decode manifest %s: %w", key, err)
		}
		out = append(out, m)
	}
	return out, nil
}

// Purge deletes the backup of id, including its manifest, and its backup
// state. It refuses to run while a replicator for id is active.
// It holds the id lock, so a manifest write queued behind it finds no
// pending flag and uploads nothing.
func (s *Service) Purge(ctx context.Context, id string) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	s.mu.Lock()
	_, active := s.reps[id]
	s.mu.Unlock()
	if active {
		return fmt.Errorf("backup: cannot purge %s while it is replicating", id)
	}
	s.cancelMaintenance(id)
	unlock, err := s.locks.lock(ctx, id)
	if err != nil {
		return fmt.Errorf("backup: purge %s: %w", id, err)
	}
	defer unlock()
	if err := s.o.Store.DeletePrefix(ctx, DBRoot(id)+"/"); err != nil {
		return fmt.Errorf("backup: purge %s: %w", id, err)
	}
	return s.o.Meta.DeleteBackupState(ctx, id)
}
