package tier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// errMarkerUnverified means HealTombstones ran before the node marker was
// read in this process.
var errMarkerUnverified = errors.New("tier: the node marker was not read in this process")

// absentTombstone reports whether d is a tombstone for a gone record (see
// meta.Database.OwnerAbsent).
func absentTombstone(d meta.Database) bool {
	return d.State == meta.StateReleased && d.OwnedElsewhere && d.OwnerAbsent && d.PurgedAt == nil
}

// HealTombstones puts back every tombstone for a gone record whose
// ownership record names this node again at the row's generation, still
// owned: the record was missing only because the node ran against the
// wrong bucket, or the bucket lost it for a while. It runs once the node
// marker was read in this process, and otherwise returns an error. A
// tombstone of an owned row becomes active again when its local file is
// there, and offloaded when not, at the offload point of the bucket's
// manifest if it has one. A tombstone of a row this node had already
// released (meta.Database.TombstoneOfRelease) becomes released again, at
// the manifest's release point, and a retried release finishes it: it never
// becomes local again, since its failed release may still land. Local files
// are never touched. The row stays fenced: for an active or offloaded row
// the ownership check (see CheckOwner) reads the record once more and lifts
// the fence, so nothing is uploaded before then. Tombstones whose record is
// still missing or names anything else stay. The error joins the failures,
// such as unreadable records; a later call retries.
func (t *Tierer) HealTombstones(ctx context.Context) error {
	_, err := t.healTombstones(ctx, nil)
	return err
}

// healTombstones runs HealTombstones on the ids of only, or on every row
// when only is nil, and returns the ids that failed.
func (t *Tierer) healTombstones(ctx context.Context, only []string) ([]string, error) {
	if t.o.Backups == nil || t.o.NodeID == "" {
		return nil, nil
	}
	if !t.o.Backups.NodeMarkerVerified() {
		return only, errMarkerUnverified
	}
	ids := only
	if ids == nil {
		dbs, err := t.o.Store.ListAllDatabases(ctx)
		if err != nil {
			return nil, fmt.Errorf("tier: list databases: %w", err)
		}
		ids = []string{}
		for _, d := range dbs {
			if absentTombstone(d) {
				ids = append(ids, d.ID)
			}
		}
	}
	var failed []string
	var errs []error
	for _, id := range ids {
		if err := t.healTombstone(ctx, id); err != nil {
			failed = append(failed, id)
			errs = append(errs, fmt.Errorf("%s: %w", id, err))
		}
	}
	return failed, errors.Join(errs...)
}

// healMaxInterval is the longest wait between two background passes of
// HealTombstones over the tombstones whose pass failed.
var healMaxInterval = 5 * time.Minute

// StartHealing runs HealTombstones in the background: once the node marker
// is verified, and then again for the tombstones that failed, after
// ownerRecheckInterval, doubling up to healMaxInterval, until none fails.
// It stops at Close, or once the node marker check has stopped for good
// (backup.Service.NodeMarkerRefused).
func (t *Tierer) StartHealing() {
	if t.o.Backups == nil {
		return
	}
	t.mu.Lock()
	if t.closed || t.healDone != nil {
		t.mu.Unlock()
		return
	}
	done := make(chan struct{})
	t.healDone = done
	t.wg.Add(1)
	t.mu.Unlock()
	go func() {
		defer t.wg.Done()
		defer close(done)
		var only []string
		wait := ownerRecheckInterval
		for {
			if t.o.Backups.NodeMarkerRefused() {
				return
			}
			failed, err := t.healTombstones(t.ctx, only)
			switch {
			case err == nil:
				return
			case errors.Is(err, errMarkerUnverified):
				// No bucket read was made; poll at the usual interval.
				wait = ownerRecheckInterval
			default:
				slog.Warn("tier: could not check tombstones for a gone record; retrying", "error", err, "retry_in", wait)
				only = failed
			}
			select {
			case <-t.ctx.Done():
				return
			case <-time.After(wait):
			}
			if !errors.Is(err, errMarkerUnverified) {
				wait = min(2*wait, healMaxInterval)
			}
		}
	}()
}

// healTombstone is HealTombstones for id.
func (t *Tierer) healTombstone(ctx context.Context, id string) error {
	d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if errors.Is(err, meta.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !absentTombstone(d) {
		return nil
	}
	// Read outside Exclusive first: most such records are still missing.
	if ok, err := t.recordNamesRow(ctx, d); err != nil || !ok {
		return err
	}
	return t.o.Manager.Exclusive(ctx, id, func() error {
		d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			return err
		}
		if !absentTombstone(d) {
			return nil
		}
		if ok, err := t.recordNamesRow(ctx, d); err != nil || !ok {
			return err
		}
		dir := dbmanager.DBDir(t.o.DataDir, id)
		var state string
		switch {
		case d.TombstoneOfRelease:
			state = meta.StateReleased
		case hasFile(filepath.Join(dir, "data.db")):
			state = meta.StateActive
		default:
			state = meta.StateOffloaded
		}
		var point *meta.OffloadPoint
		if state != meta.StateActive {
			if point, err = t.manifestPoint(ctx, id); err != nil {
				return err
			}
		}
		wctx := context.WithoutCancel(ctx)
		// Under the id lock, as tombstone marks it; the fence stays.
		if err := t.o.Backups.Locked(wctx, id, func() error {
			t.o.Backups.Fence(id)
			return t.o.Store.RestoreAbsentTombstone(wctx, id, d.OwnerGeneration, state, point)
		}); err != nil {
			return fmt.Errorf("restore tombstone: %w", err)
		}
		slog.Warn("tier: the ownership record names this node again; the tombstone for a gone record is restored",
			"db", id, "state", state, "generation", d.OwnerGeneration, "point", pointTXID(point), "dir", dir)
		if state == meta.StateReleased {
			// Fenced for good; a retried release finishes it.
			return nil
		}
		t.mu.Lock()
		delete(t.ownerFailures, id)
		t.mu.Unlock()
		d, err = t.o.Store.GetDatabaseIncludingDeleted(wctx, id)
		if err != nil {
			return err
		}
		// The confirming read: it lifts the fence. A record that cannot
		// be read now leaves the row fenced for the recheck loop; one
		// that changed meanwhile makes the row a tombstone again.
		if err := t.verifyOwner(wctx, d, true); err != nil && !errors.Is(err, ErrOwnerUnchecked) && !errors.Is(err, ErrNotOnNode) {
			return err
		}
		return nil
	})
}

// manifestPoint returns the offload or release point of the bucket's
// manifest of id: nil when the manifest is reliably absent or has none, and
// an error when it cannot be read, so the heal is retried later instead of
// restoring the row without a point the bucket holds.
func (t *Tierer) manifestPoint(ctx context.Context, id string) (*meta.OffloadPoint, error) {
	m, err := t.readManifest(ctx, id)
	switch {
	case errors.Is(err, ErrNotInBucket):
		slog.Warn("tier: a restored tombstone has no manifest; restored without an offload point", "db", id)
		return nil, nil
	case err != nil:
		return nil, err
	case m.OffloadChecksum == nil:
		return nil, nil
	}
	return &meta.OffloadPoint{TXID: m.OffloadTXID, Checksum: *m.OffloadChecksum}, nil
}

// recordNamesRow reports whether the ownership record of d names this node
// at d's generation, owned.
func (t *Tierer) recordNamesRow(ctx context.Context, d meta.Database) (bool, error) {
	o, _, found, err := t.readOwnerWithin(ctx, d.ID, ownerCheckTimeout)
	if err != nil {
		return false, err
	}
	return found && o == (backup.Owner{Node: t.o.NodeID, Generation: d.OwnerGeneration, State: backup.OwnerOwned}), nil
}
