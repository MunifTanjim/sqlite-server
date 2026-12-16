package server

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
)

const purgeInterval = time.Hour

// runPurge runs purgeOnce every purgeInterval until ctx ends.
func (s *Server) runPurge(ctx context.Context) {
	t := time.NewTicker(purgeInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.purgeOnce(ctx, time.Now())
		}
	}
}

// purgeOnce removes the files and backups of databases deleted more than
// --deleted-retention before now, and marks them purged. A database that
// fails is logged and skipped; the next pass retries it. Usage rows stay.
func (s *Server) purgeOnce(ctx context.Context, now time.Time) {
	ids, err := s.store.ListPurgeable(ctx, now.Add(-s.cfg.DeletedRetention))
	if err != nil {
		slog.Error("purge: list purgeable databases", "err", err)
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		err := s.manager.Exclusive(ctx, id, func() error {
			if err := os.RemoveAll(dbmanager.DBDir(s.cfg.DataDir, id)); err != nil {
				return err
			}
			if s.backups != nil {
				return s.backups.Purge(ctx, id)
			}
			return nil
		})
		if err == nil {
			err = s.store.MarkPurged(ctx, id, now)
		}
		if err != nil {
			slog.Error("purge: database not purged", "db", id, "err", err)
			continue
		}
		slog.Info("purge: database purged", "db", id)
	}
}
