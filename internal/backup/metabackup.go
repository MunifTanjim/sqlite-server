package backup

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

const defaultMetaInterval = time.Minute

// MetaBackup uploads snapshots of the meta database to Store under MetaKey(NodeID).
type MetaBackup struct {
	Store Store
	// NodeID is the id of the node whose meta database this is.
	NodeID string
	Meta   *meta.Store
	// MetaPath is the path of meta.db; its -wal file is watched for changes.
	MetaPath string
	// TempDir holds the snapshot while it uploads; it defaults to the
	// directory of MetaPath.
	TempDir string
	// Interval is how often changes are checked; it defaults to 1 minute.
	Interval time.Duration

	mu   sync.Mutex // serializes uploads and guards last
	last fileSig

	lastSuccess atomic.Int64 // Unix nanoseconds; 0 before the first upload
}

// LastSuccess returns when the last upload finished, or the zero time.
func (m *MetaBackup) LastSuccess() time.Time {
	ns := m.lastSuccess.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// fileSig is the size and mtime of meta.db and meta.db-wal.
type fileSig [2]struct {
	size  int64
	mtime time.Time
}

func (m *MetaBackup) sig() fileSig {
	var s fileSig
	for i, p := range []string{m.MetaPath, m.MetaPath + "-wal"} {
		if fi, err := os.Stat(p); err == nil {
			s[i].size, s[i].mtime = fi.Size(), fi.ModTime()
		}
	}
	return s
}

// Run uploads the meta database when it has changed since the last upload,
// every Interval, until ctx ends. A failed upload is logged and retried at
// the next tick.
func (m *MetaBackup) Run(ctx context.Context) {
	interval := m.Interval
	if interval <= 0 {
		interval = defaultMetaInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if err := m.uploadIfChanged(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("backup: upload meta database", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Final uploads the meta database once, changed or not. Call it after the
// last write and before closing the meta store.
func (m *MetaBackup) Final(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.uploadLocked(ctx)
}

func (m *MetaBackup) uploadIfChanged(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sig() == m.last {
		return nil
	}
	return m.uploadLocked(ctx)
}

// uploadLocked records the file signature taken before the snapshot, so a
// change during the upload triggers another one.
func (m *MetaBackup) uploadLocked(ctx context.Context) error {
	s := m.sig()
	if err := m.upload(ctx); err != nil {
		return err
	}
	m.last = s
	m.lastSuccess.Store(time.Now().UnixNano())
	return nil
}

func (m *MetaBackup) upload(ctx context.Context) error {
	dir := m.TempDir
	if dir == "" {
		dir = filepath.Dir(m.MetaPath)
	}
	tmp := filepath.Join(dir, "meta-backup.tmp.db")
	// VACUUM INTO needs a target that does not exist.
	if err := os.Remove(tmp); err != nil && !os.IsNotExist(err) {
		return err
	}
	defer os.Remove(tmp)
	if err := m.Meta.SnapshotTo(ctx, tmp); err != nil {
		return fmt.Errorf("snapshot meta database: %w", err)
	}
	f, err := os.Open(tmp)
	if err != nil {
		return err
	}
	defer f.Close()
	return m.Store.Put(ctx, MetaKey(m.NodeID), f)
}
