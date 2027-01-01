package tier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

var (
	// ErrOwnedElsewhere means the ownership record names another node, or
	// a higher generation than this node holds, or is gone although this
	// node created the database with one (the owner purged it). Release
	// then writes nothing to the bucket and keeps the row as a released
	// tombstone.
	ErrOwnedElsewhere = errors.New("tier: database is owned by another node")
	// ErrOwnerReleased means the ownership record already says released by
	// this node while the row was still local. Release keeps the row as a
	// released tombstone without a snapshot or manifest.
	ErrOwnerReleased = errors.New("tier: ownership record already says released")
	// ErrBackupFailed means a release could not store the database's
	// current state, usage or manifest in the bucket. Nothing changed.
	ErrBackupFailed = errors.New("tier: could not back up database")
	// ErrOwnerUnavailable means a release could not read the ownership
	// record before it changed anything. Nothing changed.
	ErrOwnerUnavailable = errors.New("tier: could not read the ownership record")
	// ErrReleaseNotRecorded means the row is released on this node but the
	// ownership record could not be marked released. The row stays released
	// and fenced, never local again; a retry finishes the release.
	ErrReleaseNotRecorded = errors.New("tier: could not record release")
)

// ownerTimeout bounds each read or write of an ownership record.
const ownerTimeout = 10 * time.Second

// ownerAttempts is how many times settleOwner writes the record.
const ownerAttempts = 3

// Release hands database id off from this node and returns the TXID it was
// released at: the TXID of the snapshot that holds its current state, or
// the offload point of an offloaded row. It reads the ownership record
// before anything that can write to the bucket. Under ExclusiveDraining it
// closes the database, snapshots it to the bucket (offloaded rows skip
// this), calls flush (the usage meter's), writes the release manifest with
// every usage row, marks the row released and fences the id (see
// backup.Service.Fence), marks the ownership record released and removes
// the local files.
//
// The row is marked released before the ownership record, so this node
// never writes the database after the record says released. A failure
// before the row is marked changes nothing. Once the row is marked it is
// never reverted: if the record cannot be written, Release returns
// ErrReleaseNotRecorded, the database stays unavailable on this node, and a
// later Release finishes it.
//
// Releasing a released row finishes an interrupted release and returns the
// stored TXID. If the record names another node (see ErrOwnedElsewhere),
// Release writes nothing to the bucket, keeps the row as a released
// tombstone and returns ErrOwnedElsewhere, then and on every later call.
func (t *Tierer) Release(ctx context.Context, id string, flush func(context.Context) error) (uint64, error) {
	if t.o.Backups == nil {
		return 0, ErrBackupsDisabled
	}
	if t.o.NodeID == "" {
		return 0, errors.New("tier: release needs a node id")
	}
	if !t.o.Backups.NodeMarkerVerified() {
		return 0, fmt.Errorf("%w: %w", ErrOwnerUnavailable, errMarkerUnverified)
	}
	d, err := t.o.Store.GetDatabase(ctx, id)
	if err != nil {
		return 0, err
	}
	if d.State != meta.StateReleased {
		// Read before prepareOffload and the close, which can upload.
		o, _, found, err := t.readOwner(ctx, id)
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrOwnerUnavailable, err)
		}
		how, err := t.ownedElsewhere(ctx, o, found, d)
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrOwnerUnavailable, err)
		}
		switch {
		case how != notElsewhere:
			// The close below must not sync to the prefix either.
			t.o.Backups.Fence(id)
		case found && o.State == backup.OwnerReleased:
			t.o.Backups.Fence(id)
		case d.State == meta.StateActive:
			// A database without a clean stop is opened until its backup
			// has caught up, as for an offload; the close below then
			// stops it cleanly.
			if err := t.prepareOffload(ctx, d); err != nil {
				if errors.Is(err, dbmanager.ErrUnavailable) || errors.Is(err, dbmanager.ErrClosed) || ctx.Err() != nil {
					return 0, err
				}
				return 0, fmt.Errorf("%w: %w", ErrBackupFailed, err)
			}
		}
	}
	var txid uint64
	err = t.o.Manager.ExclusiveDraining(ctx, id, t.drain(id), func() error {
		// Read again: the row may have changed while the database closed.
		d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			return err
		}
		if d.DeletedAt != nil || d.PurgedAt != nil {
			return meta.ErrNotFound
		}
		if d.State == meta.StateReleased {
			txid, err = t.finishRelease(ctx, d)
		} else {
			txid, err = t.releaseClosed(ctx, d, flush)
		}
		return err
	})
	// A fence set above stays when the release stops early: only a read
	// under Exclusive that gives the row to this node lifts it, in
	// releaseClosed. A row kept fenced this way writes no backups, so its
	// writes are refused, until such a release or a restart.
	return txid, err
}

// releaseClosed runs the release steps on the closed, active or offloaded
// database d.
func (t *Tierer) releaseClosed(ctx context.Context, d meta.Database, flush func(context.Context) error) (uint64, error) {
	id := d.ID
	// Read again under Exclusive: a record that names another node, or
	// already says released, must not get a snapshot or a manifest.
	o, _, found, err := t.readOwner(ctx, id)
	if err != nil {
		// A fence an earlier read set stays.
		return 0, fmt.Errorf("%w: %w", ErrOwnerUnavailable, err)
	}
	how, err := t.ownedElsewhere(ctx, o, found, d)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrOwnerUnavailable, err)
	}
	switch {
	case how != notElsewhere:
		return 0, t.tombstone(ctx, d, how, ErrOwnedElsewhere)
	case found && o.State == backup.OwnerReleased:
		// Never return to writing: another node may adopt it any time.
		return 0, t.tombstone(ctx, d, notElsewhere, ErrOwnerReleased)
	}
	// An earlier read may have fenced it; this one, under Exclusive, gives
	// the row (active or offloaded, never released) to this node.
	t.o.Backups.Unfence(id)
	var p *meta.OffloadPoint
	switch d.State {
	case meta.StateActive:
		sp, err := t.snapshotClosed(ctx, id)
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrBackupFailed, err)
		}
		p = &sp
	case meta.StateOffloaded:
		// The bucket holds the snapshot at the offload point.
		p = d.Offload
	}
	if flush != nil {
		if err := flush(ctx); err != nil {
			return 0, fmt.Errorf("%w: flush usage: %w", ErrBackupFailed, err)
		}
	}
	// Marks the row released and fences the id on success.
	if err := t.o.Backups.Release(ctx, id, p); err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			return 0, err
		}
		return 0, fmt.Errorf("%w: %w", ErrBackupFailed, err)
	}
	// The row is released: from here on the steps finish without ctx.
	wctx := context.WithoutCancel(ctx)
	// The row never returns to this node: an owner write that timed out
	// can still land later, and the record would then say released while
	// this node writes. A failure leaves the row released and fenced; a
	// retry finishes the release.
	taken, err := t.settleReleased(wctx, d)
	switch {
	case taken:
		if err != nil {
			slog.Error("tier: record a released row as owned by another node", "db", id, "error", err)
		}
		return 0, ErrOwnedElsewhere
	case err != nil:
		slog.Error("tier: release of the row recorded, ownership record not written; a retry finishes it", "db", id, "error", err)
		return 0, err
	}
	t.removeFiles(id)
	slog.Info("tier: database released", "db", id, "txid", pointTXID(p))
	return pointTXID(p), nil
}

// finishRelease finishes the release of the released row d: it marks the
// ownership record released if it still says owned by this node, removes
// any local files and returns the stored TXID. A record that names another
// node turns the row into an owned-elsewhere tombstone; such a tombstone
// returns ErrOwnedElsewhere and never touches the record.
func (t *Tierer) finishRelease(ctx context.Context, d meta.Database) (uint64, error) {
	t.o.Backups.Fence(d.ID)
	if d.OwnedElsewhere {
		if !d.OwnerAbsent {
			t.removeFiles(d.ID)
		}
		return 0, ErrOwnedElsewhere
	}
	wctx := context.WithoutCancel(ctx)
	taken, err := t.settleReleased(wctx, d)
	switch {
	case taken && err != nil:
		return 0, fmt.Errorf("mark owned elsewhere: %w", err)
	case taken:
		return 0, ErrOwnedElsewhere
	case err != nil:
		return 0, err
	}
	t.removeFiles(d.ID)
	return pointTXID(d.Offload), nil
}

// settleReleased runs settleOwner for the released row d. When the record
// takes d from this node, it records the row as owned elsewhere and returns
// taken true, with err the error of that recording. Otherwise err is
// settleOwner's error, nil when the record says released.
func (t *Tierer) settleReleased(ctx context.Context, d meta.Database) (taken bool, err error) {
	settled, err := t.settleOwner(ctx, d)
	switch {
	case settled:
		return false, nil
	case errors.Is(err, ErrOwnedElsewhere):
		return true, t.markReleasedElsewhere(ctx, d.ID, err)
	}
	return false, err
}

// settleOwner makes the ownership record of d say released by this node.
// settled reports that it does. Otherwise err is ErrOwnedElsewhere, or
// ErrReleaseNotRecorded when the record could not be read or written; the
// outcome of the last write is then unknown. It reads the record before
// each write, so a write that landed despite an error is found.
func (t *Tierer) settleOwner(ctx context.Context, d meta.Database) (settled bool, err error) {
	var werr error
	for attempt := 0; attempt < ownerAttempts; attempt++ {
		o, version, found, err := t.readOwner(ctx, d.ID)
		var how elsewhere
		if err == nil {
			how, err = t.ownedElsewhere(ctx, o, found, d)
		}
		switch {
		case err != nil:
			if werr != nil {
				err = fmt.Errorf("%w (after write error: %v)", err, werr)
			}
			return false, fmt.Errorf("%w: %w", ErrReleaseNotRecorded, err)
		case how == elsewhereForeign:
			return false, ErrOwnedElsewhere
		case how == elsewhereGone:
			return false, errRecordGone
		case found && o.State == backup.OwnerReleased:
			return true, nil
		}
		werr = t.writeOwnerReleased(ctx, d, o, version, found)
		if werr == nil {
			return true, nil
		}
	}
	return false, fmt.Errorf("%w: %w", ErrReleaseNotRecorded, werr)
}

// writeOwnerReleased writes the ownership record of d as released by this
// node: a new record when found is false, else a replacement of o at version.
func (t *Tierer) writeOwnerReleased(ctx context.Context, d meta.Database, o backup.Owner, version string, found bool) error {
	ctx, cancel := context.WithTimeout(ctx, ownerTimeout)
	defer cancel()
	st := t.o.Backups.Store()
	if !found {
		return backup.CreateOwner(ctx, st, d.ID, backup.Owner{Node: t.o.NodeID, Generation: d.OwnerGeneration, State: backup.OwnerReleased})
	}
	o.State = backup.OwnerReleased
	return backup.UpdateOwner(ctx, st, d.ID, o, version)
}

// readOwner reads the ownership record of id; found is false when there is
// none.
func (t *Tierer) readOwner(ctx context.Context, id string) (o backup.Owner, version string, found bool, err error) {
	return t.readOwnerWithin(ctx, id, ownerTimeout)
}

// readOwnerWithin is readOwner with its own timeout.
func (t *Tierer) readOwnerWithin(ctx context.Context, id string, timeout time.Duration) (o backup.Owner, version string, found bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	o, version, err = backup.ReadOwner(ctx, t.o.Backups.Store(), id)
	if errors.Is(err, backup.ErrNotExist) {
		return backup.Owner{}, "", false, nil
	}
	return o, version, err == nil, err
}

// elsewhere is how a record takes a database from this node.
type elsewhere int

const (
	notElsewhere elsewhere = iota
	// elsewhereForeign: the record names another node or a later
	// generation.
	elsewhereForeign
	// elsewhereGone: the record and the manifest are gone, as a purge
	// leaves them, although the database was created with a record.
	elsewhereGone
)

// errAbsenceUnconfirmed means the ownership record of a database created
// with one is absent, but nothing confirms that it is gone: the node marker
// was not read in this process, or the manifest is still there.
var errAbsenceUnconfirmed = errors.New("tier: ownership record is absent but its absence is not confirmed")

// errRecordGone is ErrOwnedElsewhere for a record that is gone; see
// elsewhereGone.
var errRecordGone = fmt.Errorf("%w (ownership record gone)", ErrOwnedElsewhere)

// ownedElsewhere reports whether the record o (found or not) takes d from
// this node. A record that names another node or a later generation does.
// A missing record of a database from before ownership records
// (generation 0) does not: it is created. A missing record of a database
// created with one (generation 1 or later) means the node that owned it
// purged it only when all of these hold: the read found the object absent
// (not a bucket error), the node marker was read in this process, and the
// database's manifest is gone too, as a purge leaves it. Otherwise it
// returns an error wrapping errAbsenceUnconfirmed, and the caller treats
// ownership as unchecked.
func (t *Tierer) ownedElsewhere(ctx context.Context, o backup.Owner, found bool, d meta.Database) (elsewhere, error) {
	if found {
		if o.Node != t.o.NodeID || o.Generation > d.OwnerGeneration {
			return elsewhereForeign, nil
		}
		return notElsewhere, nil
	}
	if d.OwnerGeneration == 0 {
		return notElsewhere, nil
	}
	if !t.o.Backups.NodeMarkerVerified() {
		return notElsewhere, fmt.Errorf("%w: the node marker was not read in this process", errAbsenceUnconfirmed)
	}
	ctx, cancel := context.WithTimeout(ctx, ownerTimeout)
	defer cancel()
	_, err := backup.ReadManifest(ctx, t.o.Backups.Store(), d.ID)
	switch {
	case errors.Is(err, backup.ErrNotExist):
		return elsewhereGone, nil
	case err != nil:
		return notElsewhere, fmt.Errorf("%w: read manifest: %w", errAbsenceUnconfirmed, err)
	}
	return notElsewhere, fmt.Errorf("%w: the manifest is still in the bucket", errAbsenceUnconfirmed)
}

// tombstone turns d into a released row without writing to the bucket,
// fences its id and returns ret. how records why: a record that says
// released by this node (notElsewhere), names another node
// (elsewhereForeign) or is gone (elsewhereGone). The last two mark the row
// owned elsewhere, so later releases never write the record. The local
// files are removed, except for a gone record: an absence can still be
// wrong (a bucket that lost objects, an operator's mistake), and the files
// may hold writes no backup has, so they stay on disk for an operator, and
// HealTombstones puts the row back if the record names this node again.
func (t *Tierer) tombstone(ctx context.Context, d meta.Database, how elsewhere, ret error) error {
	t.o.Backups.Fence(d.ID)
	// Under the id lock, so a fence decision of the ownership check cannot
	// interleave (see liftFence).
	wctx := context.WithoutCancel(ctx)
	if err := t.o.Backups.Locked(wctx, d.ID, func() error {
		t.o.Backups.Fence(d.ID)
		return t.o.Store.MarkTombstone(wctx, d.ID, how != notElsewhere, how == elsewhereGone)
	}); err != nil {
		return fmt.Errorf("mark released: %w", err)
	}
	if how == elsewhereGone {
		slog.Warn("tier: ownership record and manifest are gone; kept as a released tombstone, local files kept for an operator",
			"db", d.ID, "dir", dbmanager.DBDir(t.o.DataDir, d.ID))
		return ret
	}
	slog.Warn("tier: database is not this node's; kept as a released tombstone", "db", d.ID, "reason", ret)
	t.removeFiles(d.ID)
	return ret
}

// markReleasedElsewhere records the released row id as owned elsewhere
// after settleOwner returned err (wrapping ErrOwnedElsewhere), and removes
// its local files unless the record was gone.
func (t *Tierer) markReleasedElsewhere(ctx context.Context, id string, err error) error {
	how := elsewhereForeign
	if errors.Is(err, errRecordGone) {
		how = elsewhereGone
	}
	if merr := t.o.Store.MarkTombstone(ctx, id, true, how == elsewhereGone); merr != nil {
		return merr
	}
	if how == elsewhereForeign {
		t.removeFiles(id)
	}
	return nil
}

// removeFiles deletes the local files of a released database. A failure is
// logged; CleanLeftovers retries at the next start.
func (t *Tierer) removeFiles(id string) {
	dir := dbmanager.DBDir(t.o.DataDir, id)
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return
	}
	if err := backup.RemoveDir(dir); err != nil {
		slog.Error("tier: local files of a released database not removed; the next start removes them", "db", id, "error", err)
	}
}

func pointTXID(p *meta.OffloadPoint) uint64 {
	if p == nil {
		return 0
	}
	return p.TXID
}
