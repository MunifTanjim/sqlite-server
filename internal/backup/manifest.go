package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// ErrReleased is returned by the manifest writers for a database released
// to another node: its manifest belongs to the node that owns it now, so
// this node no longer writes it.
var ErrReleased = errors.New("backup: database is released")

// releaseAttempts is how many times Release builds the manifest when the
// row keeps changing under it.
const releaseAttempts = 3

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
	// Offloaded rows carry their offload point, released rows the point
	// they were released at, so the next cold start can be checked.
	if (d.State == meta.StateOffloaded || d.State == meta.StateReleased) && d.Offload != nil {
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

// UsageRows returns the usage rows m carries; none unless m is a release
// manifest.
func (m Manifest) UsageRows() []meta.Usage {
	out := make([]meta.Usage, 0, len(m.Usage))
	for _, u := range m.Usage {
		out = append(out, meta.Usage{
			Month: u.Month, RowsRead: u.RowsRead, RowsWritten: u.RowsWritten,
			QuotaRowsRead: u.QuotaRowsRead, QuotaRowsWritten: u.QuotaRowsWritten, Active: u.Active,
		})
	}
	return out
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
// database, so it writes once more. For a released row it writes nothing and
// returns ErrReleased. Callers log failures.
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
		if d.State == meta.StateReleased {
			return time.Time{}, 0, ErrReleased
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
// written. For a released row it uploads nothing, leaves the flag as it is
// and returns ErrReleased, whether or not the flag is set. It holds the id lock throughout, so writes for one id cannot land
// out of order and cannot follow Purge; a write that finds the flag set again
// meanwhile leaves it set, so the next write carries the change. The wait for
// the lock is bounded by manifestTimeout. It uploads nothing when the flag is
// not set, or when the row does not exist or is purged.
func (s *Service) WriteManifestOf(ctx context.Context, id string) error {
	return s.writeManifestLocked(ctx, id, false)
}

// writeManifestLocked is WriteManifestOf; with force set it writes the
// manifest even when the pending flag is not set.
func (s *Service) writeManifestLocked(ctx context.Context, id string, force bool) error {
	return s.writeManifestOpts(ctx, id, force, false)
}

func (s *Service) writeManifestOpts(ctx context.Context, id string, force, withUsage bool) error {
	// Before the lock: the check may tombstone the database, which closes it.
	s.checkOwner(ctx, id)
	lctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	unlock, err := s.locks.lock(lctx, id)
	cancel()
	if err != nil {
		return fmt.Errorf("wait for manifest lock: %w", err)
	}
	defer unlock()
	// A released row is refused even without a pending flag, so a token
	// change that committed after the release is reported, never taken for
	// written.
	d, err := manifestRow(ctx, s.o.Meta, id)
	if err != nil {
		return err
	}
	if d != nil && d.State == meta.StateReleased {
		return ErrReleased
	}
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
		// ErrReleased keeps the flag: the change it marks is in no manifest.
		return err
	}
	if err := s.o.Meta.ClearManifestPending(ctx, id, written, gen); err != nil {
		return fmt.Errorf("clear manifest pending: %w", err)
	}
	return nil
}

// Release writes the release manifest of id, with its tokens, every usage
// row and release point p (nil for none), then marks the row released with p
// and clears its pending flag. It holds the id lock throughout, so no other
// manifest write for id lands in between, and a writer that waits for the
// lock afterwards finds the row released and writes nothing. If the row or
// its tokens change between building the manifest and marking the row, it
// builds the manifest again. On failure the row is unchanged, and if a
// release manifest may have been stored, the row's manifest is flagged so the
// sweeper replaces it. On success the id is fenced (see Fence). The database
// must be closed and not replicating. It returns meta.ErrNotFound for an
// unknown, deleted or purged row and ErrReleased for a released one.
func (s *Service) Release(ctx context.Context, id string, p *meta.OffloadPoint) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	s.mu.Lock()
	_, active := s.reps[id]
	_, dead := s.dead[id]
	s.mu.Unlock()
	if active || dead {
		return fmt.Errorf("backup: cannot release %s while it is replicating", id)
	}
	// Close-time maintenance would write to the bucket after the release.
	s.cancelMaintenance(id)
	lctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	unlock, err := s.locks.lock(lctx, id)
	cancel()
	if err != nil {
		return fmt.Errorf("wait for manifest lock: %w", err)
	}
	defer unlock()
	put := false
	err = s.release(ctx, id, p, &put)
	if err == nil {
		s.Fence(id)
		return nil
	}
	if put {
		// The stored manifest may be the release manifest of a row that
		// stays here.
		if ferr := s.o.Meta.MarkManifestPending(context.WithoutCancel(ctx), id); ferr != nil {
			slog.Error("backup: flag manifest after a failed release", "id", id, "error", ferr)
		}
	}
	return err
}

// release is Release under the id lock; put is set once a manifest put was
// attempted.
func (s *Service) release(ctx context.Context, id string, p *meta.OffloadPoint, put *bool) error {
	for attempt := 0; attempt < releaseAttempts; attempt++ {
		_, gen, err := s.o.Meta.ManifestPending(ctx, id)
		if err != nil {
			return fmt.Errorf("read manifest pending: %w", err)
		}
		d, err := manifestRow(ctx, s.o.Meta, id)
		if err != nil {
			return err
		}
		switch {
		case d == nil || d.DeletedAt != nil || d.PurgedAt != nil:
			return meta.ErrNotFound
		case d.State == meta.StateReleased:
			return ErrReleased
		}
		r := *d
		r.State, r.Offload = meta.StateReleased, p
		m, err := manifestFor(ctx, s.o.Meta, r, true)
		if err != nil {
			return err
		}
		*put = true
		if err := putManifest(ctx, s.o.Store, m); err != nil {
			return err
		}
		err = s.o.Meta.MarkReleased(ctx, id, p, gen)
		if errors.Is(err, meta.ErrChanged) {
			continue
		}
		if err != nil {
			return fmt.Errorf("mark released: %w", err)
		}
		return nil
	}
	return fmt.Errorf("backup: release %s: the database kept changing", id)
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
		if err := s.WriteManifestOf(ctx, id); err == nil || errors.Is(err, ErrReleased) {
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

// ReadManifest returns the manifest of database id stored in st. It returns
// ErrNotExist when there is none.
func ReadManifest(ctx context.Context, st Store, id string) (Manifest, error) {
	rc, err := st.Get(ctx, ManifestKey(id))
	if err != nil {
		return Manifest{}, err
	}
	defer rc.Close()
	var m Manifest
	if err := json.NewDecoder(rc).Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest of %s: %w", id, err)
	}
	return m, nil
}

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

// ErrPurgeOwnedElsewhere is returned by Purge when the ownership record of
// the database names another node. Purge then deletes nothing more.
var ErrPurgeOwnedElsewhere = errors.New("backup: database is owned by another node")

// Purge deletes the backup of id, owned by node, and its backup state. It refuses to run
// while a replicator for id is active or id is fenced.
//
// The ownership record is the purge's commit point. Purge deletes every
// other key first and the record last, and only while it still names this
// node. A missing record therefore means an earlier purge already deleted
// the backup, and Purge deletes no key: another node may since have created
// the id, and its keys are not ours. While the record exists, another
// node's create of the id fails.
//
// It holds the id lock, so a manifest write queued behind it finds no
// pending flag and uploads nothing.
func (s *Service) Purge(ctx context.Context, id, node string) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	s.mu.Lock()
	_, active := s.reps[id]
	s.mu.Unlock()
	if active {
		return fmt.Errorf("backup: cannot purge %s while it is replicating", id)
	}
	if s.Fenced(id) {
		return fmt.Errorf("backup: purge %s: %w", id, ErrFenced)
	}
	s.cancelMaintenance(id)
	unlock, err := s.locks.lock(ctx, id)
	if err != nil {
		return fmt.Errorf("backup: purge %s: %w", id, err)
	}
	defer unlock()
	if err := s.purgeKeys(ctx, id, node); err != nil {
		return fmt.Errorf("backup: purge %s: %w", id, err)
	}
	return s.o.Meta.DeleteBackupState(ctx, id)
}

// purgeKeys deletes the keys of id, the ownership record last. See Purge.
func (s *Service) purgeKeys(ctx context.Context, id, node string) error {
	ours := func() (bool, error) {
		o, _, err := ReadOwner(ctx, s.raw, id)
		if errors.Is(err, ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if o.Node != node {
			return false, ErrPurgeOwnedElsewhere
		}
		return true, nil
	}
	if ok, err := ours(); !ok {
		return err
	}
	objs, err := s.o.Store.List(ctx, DBRoot(id)+"/")
	if err != nil {
		return err
	}
	owner := OwnerKey(id)
	for _, o := range objs {
		// owner.json and the lock file of its conditional writes.
		if strings.HasPrefix(o.Key, owner) {
			continue
		}
		if err := s.o.Store.Delete(ctx, o.Key); err != nil && !errors.Is(err, ErrNotExist) {
			return err
		}
	}
	// Read again: a forced adopt may have taken the id meanwhile.
	if ok, err := ours(); !ok {
		return err
	}
	if err := s.o.Store.Delete(ctx, owner); err != nil && !errors.Is(err, ErrNotExist) {
		return err
	}
	return nil
}
