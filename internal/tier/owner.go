package tier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

var (
	// ErrNotOnNode means the ownership check found database id owned by
	// another node, or its record released or gone; the row is now a
	// released tombstone. Clients get 421. Its local files are removed,
	// except when the record was gone (see Tierer.tombstone).
	ErrNotOnNode = errors.New("tier: database is not on this node")
	// ErrOwnerUnchecked means the ownership record could not be read, so the
	// database stays fenced: it may be read, but nothing of it is uploaded
	// until a later check passes.
	ErrOwnerUnchecked = errors.New("tier: database ownership could not be checked")
)

// ownerRecheckInterval is the least time between two ownership checks of one
// database after a check could not read the ownership record, and how often
// the Tierer retries such checks on its own.
var ownerRecheckInterval = 5 * time.Second

// ownerCheckTimeout bounds each read or write of the ownership check. It is
// short because the first open of a database waits for it, and a failure
// only leaves the database fenced.
var ownerCheckTimeout = 2 * time.Second

// SetOwnerRecheckInterval changes ownerRecheckInterval and returns a function
// that restores it. It is for tests only and is not safe for concurrent use.
func SetOwnerRecheckInterval(d time.Duration) (restore func()) {
	old := ownerRecheckInterval
	ownerRecheckInterval = d
	return func() { ownerRecheckInterval = old }
}

// ownerVerdict is the outcome of reading the ownership record for a row.
type ownerVerdict int

const (
	verdictOurs ownerVerdict = iota
	// verdictElsewhere: another node or a later generation.
	verdictElsewhere
	// verdictGone: the record and the manifest are gone although the row
	// was created with a record (see ownedElsewhere).
	verdictGone
	// verdictReleased: released by this node while the row is not.
	verdictReleased
)

// how returns the tombstone reason of a verdict that takes the database.
func (v ownerVerdict) how() elsewhere {
	switch v {
	case verdictElsewhere:
		return elsewhereForeign
	case verdictGone:
		return elsewhereGone
	}
	return notElsewhere
}

// CheckOwner runs the ownership check of database id unless it passed in
// this process. Every database is fenced at startup (see
// backup.Service.FenceAtStart); the check reads its ownership record once
// and lifts the fence when the record names this node at the row's
// generation. A record that takes the database from this node turns it into
// a released tombstone, closing it first, and returns ErrNotOnNode. A record
// that cannot be read returns ErrOwnerUnchecked and leaves the fence; the
// check is then retried at most once every ownerRecheckInterval. It is the
// backup service's owner check for manifest writes.
func (t *Tierer) CheckOwner(ctx context.Context, id string) error {
	return t.checkOwnerOf(ctx, id, false)
}

// CheckOwnerHeld is CheckOwner for a caller that holds Manager.Exclusive on
// id, so the database is closed.
func (t *Tierer) CheckOwnerHeld(ctx context.Context, id string) error {
	return t.checkOwnerOf(ctx, id, true)
}

// CheckOwnerFresh is CheckOwnerHeld that reads the ownership record even
// when an earlier check passed: it fences id first. A purge calls it, since
// the record may have changed since that check.
func (t *Tierer) CheckOwnerFresh(ctx context.Context, id string) error {
	if t.o.Backups == nil {
		return nil
	}
	t.o.Backups.Fence(id)
	return t.CheckOwnerHeld(ctx, id)
}

func (t *Tierer) checkOwnerOf(ctx context.Context, id string, held bool) error {
	if t.o.Backups == nil || !t.o.Backups.Fenced(id) {
		return nil
	}
	d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		return err
	}
	return t.verifyOwner(ctx, d, held)
}

// verifyOwner is the ownership check of row d. held reports that nothing
// has d open and no other operation can change it: the caller holds
// Manager.Exclusive, or is the manager's Prepare hook of d's open.
func (t *Tierer) verifyOwner(ctx context.Context, d meta.Database, held bool) error {
	if t.o.Backups == nil || !t.o.Backups.Fenced(d.ID) {
		return nil
	}
	if d.State == meta.StateReleased {
		return ErrReleased
	}
	if t.o.NodeID == "" {
		return fmt.Errorf("%w: no node id", ErrOwnerUnchecked)
	}
	if !t.checkDue(d.ID) {
		return fmt.Errorf("%w: last check failed less than %s ago", ErrOwnerUnchecked, ownerRecheckInterval)
	}
	if !t.o.Backups.NodeMarkerVerified() {
		// The bucket may not be this node's: a record in it confirms
		// nothing, and none is created in it.
		t.checkFailed(d.ID)
		return fmt.Errorf("%w: %w", ErrOwnerUnchecked, errMarkerUnverified)
	}
	v, gen, err := t.ownerVerdict(ctx, d)
	if err != nil {
		t.checkFailed(d.ID)
		slog.Warn("tier: could not check database ownership; nothing is uploaded until a check passes", "db", d.ID, "error", err)
		return fmt.Errorf("%w: %w", ErrOwnerUnchecked, err)
	}
	if v == verdictOurs {
		return t.liftFence(ctx, d.ID, gen)
	}
	if held {
		return t.tombstone(ctx, d, v.how(), ErrNotOnNode)
	}
	// It may be open: close it, then decide again with the row read under
	// Exclusive.
	err = t.o.Manager.ExclusiveDraining(ctx, d.ID, t.drain(d.ID), func() error {
		d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, d.ID)
		if err != nil {
			return err
		}
		if d.State == meta.StateReleased {
			return ErrNotOnNode
		}
		return t.verifyOwner(ctx, d, true)
	})
	if err != nil && !errors.Is(err, ErrNotOnNode) {
		// Still fenced; a later check finishes it.
		t.checkFailed(d.ID)
		return fmt.Errorf("%w: %w", ErrOwnerUnchecked, err)
	}
	return err
}

// liftFence lifts the fence of id after its ownership record named this
// node at generation gen, and only once the node marker is verified in this
// process. The row is read again under the id lock Release
// holds when it marks a row released (see backup.Service.UnfenceIf): a row
// released, tombstoned or adopted at another generation since the record
// was read keeps its fence.
func (t *Tierer) liftFence(ctx context.Context, id string, gen int64) error {
	if !t.o.Backups.NodeMarkerVerified() {
		t.checkFailed(id)
		return fmt.Errorf("%w: %w", ErrOwnerUnchecked, errMarkerUnverified)
	}
	var released bool
	lifted, err := t.o.Backups.UnfenceIf(context.WithoutCancel(ctx), id, func() (bool, error) {
		d, err := t.o.Store.GetDatabaseIncludingDeleted(context.WithoutCancel(ctx), id)
		if err != nil {
			return false, err
		}
		released = d.State == meta.StateReleased
		return !released && !d.OwnedElsewhere && d.OwnerGeneration == gen, nil
	})
	switch {
	case err != nil:
		t.checkFailed(id)
		return fmt.Errorf("%w: %w", ErrOwnerUnchecked, err)
	case released:
		return ErrReleased
	case !lifted:
		// The row changed since it was read: check again later.
		t.checkFailed(id)
		return fmt.Errorf("%w: the row changed during the check", ErrOwnerUnchecked)
	}
	t.mu.Lock()
	delete(t.ownerFailures, id)
	t.mu.Unlock()
	return nil
}

// ownerVerdict reads the ownership record of d and decides who owns it; for
// verdictOurs, gen is the generation the row holds now. A database from
// before ownership records (generation 0) without one gets one, owned by
// this node at generation 1, recorded in its row. A deleted row whose purge
// started (see meta.Store.MarkPurging) and whose record is gone is this
// node's: the purge removed the record and is resumed.
func (t *Tierer) ownerVerdict(ctx context.Context, d meta.Database) (v ownerVerdict, gen int64, err error) {
	for attempt := 0; attempt < ownerAttempts; attempt++ {
		o, _, found, err := t.readOwnerWithin(ctx, d.ID, ownerCheckTimeout)
		if err != nil {
			return 0, 0, err
		}
		switch {
		case !found && d.PurgeStartedAt != nil:
			return verdictOurs, d.OwnerGeneration, nil
		case !found && d.OwnerGeneration == 0:
			err := t.createLegacyOwner(ctx, d.ID)
			if errors.Is(err, backup.ErrExists) {
				continue // created meanwhile; read it
			}
			if err != nil {
				return 0, 0, err
			}
			if err := t.o.Store.SetOwnerGeneration(context.WithoutCancel(ctx), d.ID, 1); err != nil {
				return 0, 0, err
			}
			return verdictOurs, 1, nil
		case found && d.OwnerGeneration == 0 && o == (backup.Owner{Node: t.o.NodeID, Generation: 1, State: backup.OwnerOwned}):
			// Created by an earlier check whose row update did not land.
			if err := t.o.Store.SetOwnerGeneration(context.WithoutCancel(ctx), d.ID, 1); err != nil {
				return 0, 0, err
			}
			return verdictOurs, 1, nil
		}
		how, err := t.ownedElsewhere(ctx, o, found, d)
		switch {
		case err != nil:
			return 0, 0, err
		case how == elsewhereForeign:
			return verdictElsewhere, 0, nil
		case how == elsewhereGone:
			return verdictGone, 0, nil
		case o.State == backup.OwnerReleased:
			return verdictReleased, 0, nil
		}
		return verdictOurs, d.OwnerGeneration, nil
	}
	return 0, 0, errors.New("tier: ownership record keeps changing")
}

func (t *Tierer) createLegacyOwner(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, ownerCheckTimeout)
	defer cancel()
	return backup.CreateOwner(ctx, t.o.Backups.Store(), id, backup.Owner{Node: t.o.NodeID, Generation: 1, State: backup.OwnerOwned})
}

// checkDue reports whether a check of id may read the ownership record: no
// earlier check failed, or the last failure is ownerRecheckInterval old.
func (t *Tierer) checkDue(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	at, failed := t.ownerFailures[id]
	return !failed || time.Since(at) >= ownerRecheckInterval
}

func (t *Tierer) checkFailed(id string) {
	t.mu.Lock()
	t.ownerFailures[id] = time.Now()
	t.mu.Unlock()
}

// recheckOwner starts a check of id in the background when an earlier check
// failed at least ownerRecheckInterval ago and none is running. Ensure calls
// it on every request, and recheckLoop every ownerRecheckInterval, so a
// database opened during a bucket outage starts uploading soon after the
// bucket is back, with or without further requests.
func (t *Tierer) recheckOwner(id string) {
	if t.o.Backups == nil {
		return
	}
	t.mu.Lock()
	at, failed := t.ownerFailures[id]
	if !failed || t.closed || t.rechecks[id] || time.Since(at) < ownerRecheckInterval {
		t.mu.Unlock()
		return
	}
	t.rechecks[id] = true
	t.wg.Add(1)
	t.mu.Unlock()
	go func() {
		defer t.wg.Done()
		err := t.CheckOwner(t.ctx, id)
		t.mu.Lock()
		delete(t.rechecks, id)
		if !t.o.Backups.Fenced(id) || errors.Is(err, ErrReleased) || errors.Is(err, ErrNotOnNode) || errors.Is(err, meta.ErrNotFound) {
			// Nothing left to check.
			delete(t.ownerFailures, id)
		}
		t.mu.Unlock()
		if err == nil && !t.o.Backups.Fenced(id) {
			slog.Info("tier: database ownership confirmed; uploads resume", "db", id)
		}
	}()
}

// recheckLoop retries the failed ownership checks every
// ownerRecheckInterval until Close.
func (t *Tierer) recheckLoop() {
	defer t.wg.Done()
	tick := time.NewTicker(ownerRecheckInterval)
	defer tick.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
		}
		t.mu.Lock()
		ids := make([]string, 0, len(t.ownerFailures))
		for id := range t.ownerFailures {
			ids = append(ids, id)
		}
		t.mu.Unlock()
		for _, id := range ids {
			t.recheckOwner(id)
		}
	}
}

// TombstoneHeld keeps id as an owned-elsewhere tombstone, for a caller that
// holds Manager.Exclusive on id and found its ownership record naming
// another node. It returns ErrNotOnNode once the row is marked.
func (t *Tierer) TombstoneHeld(ctx context.Context, id string) error {
	if t.o.Backups == nil {
		return nil
	}
	d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		return err
	}
	return t.tombstone(ctx, d, elsewhereForeign, ErrNotOnNode)
}
