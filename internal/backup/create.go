package backup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// BackUpNew backs up new database id before its first use, so it has a
// restorable chain from birth. It creates the local file as the first open
// would, then SnapshotClosed uploads it create-only as the level-9 snapshot
// that starts the chain (at TXID 1 unless files are stored already, as a
// replicator's new chain) and records a clean stop at that TXID, so the
// first open continues the chain without a snapshot. id must have no local
// file and no backup state, and the caller must hold it exclusively so that
// nothing opens it meanwhile. On failure the local files are removed.
func (s *Service) BackUpNew(ctx context.Context, id string) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	if s.o.Engine == nil || s.o.DataDir == "" {
		return errors.New("backup: a new database needs the engine and the data directory")
	}
	path := s.dbPath(id)
	dir := filepath.Dir(path)
	fail := func(err error) error {
		if rerr := os.RemoveAll(dir); rerr != nil {
			slog.Error("backup: remove the files of a new database whose backup failed", "id", id, "error", rerr)
		}
		return err
	}
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("backup: new database %s already has a local file", id)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := mkdirAllSync(dir); err != nil {
		return fail(err)
	}
	// Open writes the header page; close checkpoints and removes the WAL.
	db, err := s.o.Engine.Open(path, engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		return fail(fmt.Errorf("create database file: %w", err))
	}
	if err := db.Close(); err != nil {
		return fail(fmt.Errorf("close new database file: %w", err))
	}
	if err := syncFile(path); err != nil {
		return fail(err)
	}
	if err := syncDir(dir); err != nil {
		return fail(err)
	}
	if _, _, err := s.SnapshotClosed(ctx, id); err != nil {
		return fail(err)
	}
	return nil
}

// RemoveLocalFiles deletes the local directory of database id, as for a
// create that is rolled back after BackUpNew succeeded. The database must
// be closed and held exclusively.
func (s *Service) RemoveLocalFiles(id string) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	if s.o.DataDir == "" {
		return nil
	}
	dir := filepath.Dir(s.dbPath(id))
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
