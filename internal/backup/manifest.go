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

// manifestTimeout bounds each manifest write.
var manifestTimeout = 10 * time.Second

// SetManifestTimeout changes manifestTimeout and returns a function that
// restores it. It is for tests only and is not safe for concurrent use.
func SetManifestTimeout(d time.Duration) (restore func()) {
	old := manifestTimeout
	manifestTimeout = d
	return func() { manifestTimeout = old }
}

// Manifest describes a database in its backup, so the meta database can be
// rebuilt from the bucket alone. DeletedAt is nil for a live database.
type Manifest struct {
	ID               string     `json:"id"`
	TenantID         string     `json:"tenant_id"`
	MaxSizeBytes     int64      `json:"max_size_bytes"`
	RowsReadQuota    int64      `json:"rows_read_quota"`
	RowsWrittenQuota int64      `json:"rows_written_quota"`
	CreatedAt        time.Time  `json:"created_at"`
	DeletedAt        *time.Time `json:"deleted_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

// ManifestOf returns the manifest of a meta database row. Its times are in
// UTC, truncated to the millisecond like the meta database stores them.
func ManifestOf(d meta.Database) Manifest {
	var deleted *time.Time
	if d.DeletedAt != nil {
		t := manifestTime(*d.DeletedAt)
		deleted = &t
	}
	return Manifest{
		ID:               d.ID,
		TenantID:         d.TenantID,
		MaxSizeBytes:     d.MaxSizeBytes,
		RowsReadQuota:    d.RowsReadQuota,
		RowsWrittenQuota: d.RowsWrittenQuota,
		CreatedAt:        manifestTime(d.CreatedAt),
		DeletedAt:        deleted,
		UpdatedAt:        manifestTime(d.UpdatedAt),
	}
}

func manifestTime(t time.Time) time.Time { return t.Truncate(time.Millisecond).UTC() }

func writeManifest(ctx context.Context, st Store, m Manifest) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return st.Put(ctx, ManifestKey(m.ID), bytes.NewReader(b))
}

// WriteManifest stores m as the manifest of m.ID, within manifestTimeout.
func (s *Service) WriteManifest(ctx context.Context, m Manifest) error {
	ctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	defer cancel()
	return writeManifest(ctx, s.o.Store, m)
}

// writeManifestOf writes the manifest of the current meta row of id. A
// failure is logged and never returned, so callers cannot stall on it.
func writeManifestOf(ctx context.Context, st Store, ms *meta.Store, id string) {
	ctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	defer cancel()
	d, err := ms.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			slog.Warn("backup: no database row; manifest not written", "id", id)
		} else {
			slog.Error("backup: read database row for manifest", "id", id, "error", err)
		}
		return
	}
	if err := writeManifest(ctx, st, ManifestOf(d)); err != nil {
		slog.Error("backup: write manifest", "id", id, "error", err)
	}
}

// ReadManifests returns the manifest of every database in st, in id order.
func ReadManifests(ctx context.Context, st Store) ([]Manifest, error) {
	objs, err := st.List(ctx, "dbs/")
	if err != nil {
		return nil, err
	}
	var out []Manifest
	for _, o := range objs {
		id, ok := strings.CutSuffix(strings.TrimPrefix(o.Key, "dbs/"), "/manifest.json")
		if !ok || id == "" || strings.Contains(id, "/") {
			continue
		}
		rc, err := st.Get(ctx, o.Key)
		if err != nil {
			return nil, fmt.Errorf("read manifest %s: %w", o.Key, err)
		}
		var m Manifest
		err = json.NewDecoder(rc).Decode(&m)
		if _, cerr := io.Copy(io.Discard, rc); err == nil {
			err = cerr
		}
		rc.Close()
		if err != nil {
			return nil, fmt.Errorf("decode manifest %s: %w", o.Key, err)
		}
		out = append(out, m)
	}
	return out, nil
}

// Purge deletes the backup of id, including its manifest, and its backup
// state. It refuses to run while a replicator for id is active.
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
	if err := s.o.Store.DeletePrefix(ctx, DBRoot(id)+"/"); err != nil {
		return fmt.Errorf("backup: purge %s: %w", id, err)
	}
	return s.o.Meta.DeleteBackupState(ctx, id)
}
