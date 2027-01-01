package server

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/tier"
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
	cutoff := now.Add(-s.cfg.DeletedRetention)
	ids, err := s.store.ListPurgeable(ctx, cutoff)
	if err != nil {
		slog.Error("purge: list purgeable databases", "err", err)
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if err := s.purgeID(ctx, id, cutoff, now); err != nil {
			slog.Error("purge: database not purged", "db", id, "err", err)
		}
	}
}

// purgeID purges id if it is still deleted before cutoff and not yet purged.
// The row is read again under the exclusive lock, because the id may have
// been undeleted or released to another node since it was listed. Otherwise it returns nil and touches
// nothing.
func (s *Server) purgeID(ctx context.Context, id string, cutoff, now time.Time) error {
	return s.manager.Exclusive(ctx, id, func() error {
		d, err := s.store.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			return err
		}
		if d.DeletedAt == nil || !d.DeletedAt.Before(cutoff) || d.PurgedAt != nil || d.State == meta.StateReleased {
			slog.Info("purge: database no longer purgeable; skipped", "db", id)
			return nil
		}
		// It may have been adopted elsewhere since the last check: its
		// bucket prefix would then be another node's. A database from
		// before ownership records gets one here, so the purge below can
		// delete it last.
		switch err := s.tier.CheckOwnerFresh(ctx, id); {
		case errors.Is(err, tier.ErrNotOnNode):
			slog.Info("purge: database is owned by another node; skipped", "db", id)
			return nil
		case err != nil:
			return err
		}
		if s.backups != nil {
			// Recorded before the backup is deleted, owner.json last: a
			// purge cut short after owner.json is gone is resumed by
			// marking the row purged, never taken for a database another
			// node purged.
			if err := s.store.MarkPurging(ctx, id, now); err != nil {
				return err
			}
		}
		if err := os.RemoveAll(dbmanager.DBDir(s.cfg.DataDir, id)); err != nil {
			return err
		}
		if s.backups != nil {
			err := s.backups.Purge(ctx, id, s.cfg.NodeID)
			if errors.Is(err, backup.ErrPurgeOwnedElsewhere) {
				// Adopted elsewhere since the check: the prefix is now
				// another node's.
				err = s.tier.TombstoneHeld(ctx, id)
			}
			if errors.Is(err, tier.ErrNotOnNode) {
				slog.Info("purge: database is owned by another node; skipped", "db", id)
				return nil
			}
			if err != nil {
				return err
			}
		}
		if err := s.store.MarkPurged(ctx, id, now); err != nil {
			return err
		}
		slog.Info("purge: database purged", "db", id)
		return nil
	})
}
