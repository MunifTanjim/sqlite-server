package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// RecoverOptions configures Recover.
type RecoverOptions struct {
	Store  Store
	Engine engine.Engine
	// NodeID is the node whose meta backup is restored.
	NodeID string
	// DataDir is the data directory of the new node; it must hold no meta.db.
	DataDir string
	// DeletedRetention is how long after deletion a database is still restored.
	DeletedRetention time.Duration
	// Now defaults to time.Now.
	Now func() time.Time
}

// RecoverReport lists what Recover did. Skipped holds databases that were
// purged, deleted outside the retention window, or have no backup.
// Reconciled counts database rows that Recover inserted from a manifest the
// backed-up meta database lacked, plus rows it updated from a manifest newer
// than the row.
type RecoverReport struct {
	Restored, Skipped []string
	Reconciled        int
}

// Recover rebuilds a node's data directory from the backup store: the meta
// database, then the latest backup of every database that is live or was
// deleted within the retention window. Restored databases start a new backup
// chain when first opened. On failure it removes the meta database it
// created, so Recover can run again.
func Recover(ctx context.Context, o RecoverOptions) (rep RecoverReport, err error) {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NodeID == "" {
		return rep, errors.New("recover: node id is required")
	}
	metaPath := filepath.Join(o.DataDir, "meta.db")
	if _, err := os.Stat(metaPath); err == nil {
		return rep, fmt.Errorf("recover: %s already exists; recovery needs an empty data directory", metaPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return rep, err
	}
	if err := mkdirAllSync(o.DataDir); err != nil {
		return rep, err
	}
	if err := downloadMeta(ctx, o.Store, o.NodeID, metaPath); err != nil {
		return rep, err
	}
	var ms *meta.Store
	defer func() {
		if ms != nil {
			if cerr := ms.Close(); err == nil && cerr != nil {
				err = cerr
			}
		}
		if err != nil {
			removeDBFiles(metaPath)
		}
	}()
	if ms, err = meta.Open(metaPath); err != nil {
		return rep, fmt.Errorf("recover: open meta database: %w", err)
	}

	manifests, err := ReadManifests(ctx, o.Store)
	if err != nil {
		return rep, fmt.Errorf("recover: read manifests: %w", err)
	}
	for _, m := range manifests {
		d := meta.Database{
			ID: m.ID, TenantID: m.TenantID, CreatedAt: m.CreatedAt, DeletedAt: m.DeletedAt, UpdatedAt: m.UpdatedAt,
			MaxSizeBytes: m.MaxSizeBytes, RowsReadQuota: m.RowsReadQuota, RowsWrittenQuota: m.RowsWrittenQuota,
		}
		if d.UpdatedAt.IsZero() { // written before manifests had updated_at
			d.UpdatedAt = d.CreatedAt
			if d.DeletedAt != nil {
				d.UpdatedAt = *d.DeletedAt
			}
		}
		ok, err := ms.InsertRecovered(ctx, d)
		if err != nil {
			return rep, fmt.Errorf("recover: insert database %s: %w", m.ID, err)
		}
		if ok {
			rep.Reconciled++
			continue
		}
		row, err := ms.GetDatabaseIncludingDeleted(ctx, m.ID)
		if err != nil {
			return rep, fmt.Errorf("recover: read database %s: %w", m.ID, err)
		}
		if !d.UpdatedAt.After(row.UpdatedAt) {
			continue
		}
		ok, err = ms.ApplyManifest(ctx, d)
		if err != nil {
			return rep, fmt.Errorf("recover: apply manifest of %s: %w", m.ID, err)
		}
		if ok {
			rep.Reconciled++
		}
	}

	dbs, err := ms.ListAllDatabases(ctx)
	if err != nil {
		return rep, err
	}
	cutoff := o.Now().Add(-o.DeletedRetention)
	for _, d := range dbs {
		if d.PurgedAt != nil || (d.DeletedAt != nil && d.DeletedAt.Before(cutoff)) {
			rep.Skipped = append(rep.Skipped, d.ID)
			continue
		}
		if _, err := RestoreDB(ctx, o.Store, o.Engine, o.DataDir, d.ID, nil); err != nil {
			if errors.Is(err, ErrNoBackup) {
				rep.Skipped = append(rep.Skipped, d.ID)
				continue
			}
			return rep, fmt.Errorf("recover: restore %s: %w", d.ID, err)
		}
		if err := ResetBackupState(ctx, ms, d.ID, o.Now()); err != nil {
			return rep, fmt.Errorf("recover: %s: %w", d.ID, err)
		}
		rep.Restored = append(rep.Restored, d.ID)
	}
	sort.Strings(rep.Restored)
	sort.Strings(rep.Skipped)
	return rep, nil
}

// downloadMeta writes the stored meta database to path durably. A store
// without one leaves path absent.
func downloadMeta(ctx context.Context, st Store, nodeID, path string) error {
	rc, err := st.Get(ctx, MetaKey(nodeID))
	if errors.Is(err, ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("recover: get meta database: %w", err)
	}
	defer rc.Close()
	tmp := path + ".download"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	_, err = io.Copy(f, rc)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("recover: download meta database: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}
