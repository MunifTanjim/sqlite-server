package tier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// Ensure makes database id local before a client opens it. It returns nil
// when the row is not offloaded. Otherwise it starts a cold start, or joins
// the one in progress, and waits for it. A cold start restores the newest
// backup from the bucket in the background, under Manager.Exclusive, so no
// other operation on id touches its files meanwhile; it keeps running when
// ctx ends, and Ensure then returns ErrColdStartPending. A failed cold start
// returns its error to every waiter and leaves the row offloaded with no
// local files; the next Ensure starts a new one. Before the restore, the
// cold start runs the ownership check (see CheckOwner); a database another
// node owns returns ErrNotOnNode, and one whose record cannot be read
// returns ErrOwnerUnchecked and stays offloaded. Ensure also retries, in the
// background and at most once every ownerRecheckInterval, the ownership
// check of an open database whose check could not read the record.
func (t *Tierer) Ensure(ctx context.Context, id string) error {
	t.recheckOwner(id)
	t.mu.Lock()
	f := t.flights[id]
	t.mu.Unlock()
	if f == nil {
		// A local read, without cancellation: only the wait for the
		// restore is bounded by ctx.
		d, err := t.o.Store.GetDatabase(context.WithoutCancel(ctx), id)
		if err != nil {
			return err
		}
		if d.State != meta.StateOffloaded {
			return nil
		}
		if t.o.Backups == nil || t.o.BucketStore == nil || t.o.Engine == nil {
			return ErrBackupsDisabled
		}
		if f, err = t.startColdStart(id); err != nil {
			return err
		}
	}
	select {
	case <-f.done:
		return f.err
	case <-ctx.Done():
		return ErrColdStartPending
	}
}

// NeedsEnsure is the per-request part of Ensure that needs no row read, for
// a caller that read the row of id with state. It retries a failed
// ownership check as Ensure does, and reports whether the caller must call
// Ensure: the row is offloaded, or a cold start of id is still in progress
// (it marks the row active before it lets the database open).
func (t *Tierer) NeedsEnsure(id, state string) bool {
	t.recheckOwner(id)
	return state == meta.StateOffloaded || t.coldStarting(id)
}

// Exclude runs fn while no cold start of id can start, for an operation that
// changes the row, such as a delete, without holding Manager.Exclusive. It
// returns ErrColdStartPending without running fn while a cold start of id is
// in progress.
func (t *Tierer) Exclude(id string, fn func() error) error {
	t.mu.Lock()
	if t.flights[id] != nil {
		t.mu.Unlock()
		return ErrColdStartPending
	}
	t.held[id]++
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		if t.held[id]--; t.held[id] == 0 {
			delete(t.held, id)
		}
		t.mu.Unlock()
	}()
	return fn()
}

// coldStarting reports whether a cold start of id is in progress.
func (t *Tierer) coldStarting(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.flights[id] != nil
}

// startColdStart returns the cold start of id in progress, or starts one.
func (t *Tierer) startColdStart(id string) (*flight, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, dbmanager.ErrClosed
	}
	if f := t.flights[id]; f != nil {
		return f, nil
	}
	if t.held[id] > 0 {
		return nil, ErrBusy
	}
	f := &flight{done: make(chan struct{})}
	t.flights[id] = f
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		f.err = t.coldStart(id)
		t.mu.Lock()
		delete(t.flights, id)
		t.mu.Unlock()
		close(f.done)
	}()
	return f, nil
}

// coldStart restores the offloaded database id under Exclusive.
func (t *Tierer) coldStart(id string) error {
	ctx, cancel := context.WithTimeout(t.ctx, coldStartTimeout)
	defer cancel()
	start := time.Now()
	var restored bool
	err := t.o.Manager.Exclusive(ctx, id, func() error {
		// Read again: the row may have changed before the id was held.
		d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			return err
		}
		switch {
		case d.DeletedAt != nil || d.PurgedAt != nil:
			return meta.ErrNotFound
		case d.State != meta.StateOffloaded:
			return nil
		}
		if err := t.verifyOwner(ctx, d, true); err != nil {
			return err
		}
		restored = true
		return t.restoreOffloaded(ctx, d)
	})
	// Only a restore that ran and failed is a failure. A refusal, such as
	// ErrUnavailable while another operation holds the id or ErrNotFound
	// for a row deleted first, is not.
	switch {
	case err != nil && restored && errors.Is(err, backup.ErrNoBackup):
		t.coldStartFailures.Add(1)
		slog.Error("tier: cold start failed: the database has no backup in the bucket; it stays offloaded", "db", id)
		return err
	case err != nil && restored:
		t.coldStartFailures.Add(1)
		slog.Error("tier: cold start failed; the database stays offloaded", "db", id, "error", err)
		return err
	case err != nil:
		t.coldStartRefusals.Add(1)
		slog.Info("tier: cold start refused; the database stays offloaded", "db", id, "error", err)
		return err
	case restored:
		t.coldStarts.Add(1)
		if t.o.Metrics != nil {
			t.o.Metrics.ObserveColdStart(time.Since(start))
		}
		slog.Info("tier: database restored from the bucket", "db", id, "duration", time.Since(start))
	}
	return nil
}

// restoreOffloaded restores the offloaded database d into its directory,
// checks it against the offload point, seeds the backup state so the chain
// continues and marks the row active. Any failure removes the local files,
// so the row stays offloaded with nothing local.
func (t *Tierer) restoreOffloaded(ctx context.Context, d meta.Database) error {
	id := d.ID
	dir := dbmanager.DBDir(t.o.DataDir, id)
	fail := func(err error) error {
		if rerr := backup.RemoveDir(dir); rerr != nil {
			slog.Error("tier: remove the files of a failed cold start; the next start removes them", "db", id, "error", rerr)
		}
		return err
	}
	res, err := backup.RestoreDBWith(ctx, t.o.BucketStore, t.o.Engine, t.o.DataDir, id, nil,
		backup.RestoreOptions{SkipIntegrityCheck: true, Concurrency: t.o.RestoreConcurrency})
	if err != nil {
		return fail(fmt.Errorf("restore: %w", err))
	}
	// Rows without a point (none was recorded) skip the check.
	if p := d.Offload; p != nil && (res.TXID != p.TXID || res.PostApplyChecksum != p.Checksum) {
		return fail(fmt.Errorf("%w: restored txid %d checksum %d, offloaded at txid %d checksum %d",
			ErrRestoreMismatch, res.TXID, res.PostApplyChecksum, p.TXID, p.Checksum))
	}
	// The file is in place: finish without ctx, so a cancellation cannot
	// stop between seeding the state and marking the row.
	wctx := context.WithoutCancel(ctx)
	if err := backup.SeedRestoredState(wctx, t.o.Store, id, res.TXID, res.PostApplyChecksum, t.o.Now()); err != nil {
		return fail(fmt.Errorf("seed backup state: %w", err))
	}
	if beforeMarkRestored != nil {
		beforeMarkRestored(id)
	}
	if err := t.o.Store.MarkRestored(wctx, id); err != nil {
		return fail(fmt.Errorf("mark active: %w", err))
	}
	// A client asked for it: without the touch, a sweep could take it for
	// idle before the client's own use is recorded.
	t.Touch(id)
	// MarkRestored flagged the manifest; the sweeper retries on failure.
	if err := t.o.Backups.WriteManifestOf(wctx, id); err != nil {
		slog.Warn("tier: write manifest after cold start; the sweeper retries", "db", id, "error", err)
	}
	return nil
}

// markRestoredAttempts is the number of tries MarkRestored makes,
// markRestoredRetryDelay apart.
const (
	markRestoredAttempts   = 3
	markRestoredRetryDelay = 100 * time.Millisecond
)

// MarkRestored marks the offloaded database id active after an admin restore
// put its file in place under Exclusive, which the caller still holds. If
// that fails, the local files are removed and the row stays offloaded. The
// restore started a new chain, so the row's offload point no longer matches
// the newest backup, and cold starts of id fail until another admin restore
// succeeds.
func (t *Tierer) MarkRestored(ctx context.Context, id string) error {
	err := backup.Retry(markRestoredAttempts, markRestoredRetryDelay, func() error {
		return t.o.Store.MarkRestored(ctx, id)
	})
	if err == nil {
		return nil
	}
	slog.Error("tier: restored an offloaded database but could not mark it active; files removed, cold starts fail until another restore", "db", id, "error", err)
	if rerr := backup.RemoveDir(dbmanager.DBDir(t.o.DataDir, id)); rerr != nil {
		slog.Error("tier: remove the files of an offloaded database; the next start removes them", "db", id, "error", rerr)
	}
	return fmt.Errorf("mark restored database active: %w", err)
}
