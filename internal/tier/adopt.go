package tier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

var (
	// ErrNotInBucket means adopt found no manifest of the database in the
	// bucket.
	ErrNotInBucket = errors.New("tier: database not found in bucket")
	// ErrNoOwnerRecord means adopt without force found no ownership record:
	// a database from before records may still be served by a node that
	// never wrote one.
	ErrNoOwnerRecord = errors.New("tier: database has no ownership record")
	// ErrOwnerConflict means the ownership record changed while adopt
	// wrote it. Nothing changed; a retry reads it again.
	ErrOwnerConflict = errors.New("tier: ownership record changed")
	// ErrOwnerNotWritten means adopt could not write the ownership record.
	// The write may have landed; a retry finishes the adopt either way.
	ErrOwnerNotWritten = errors.New("tier: could not write the ownership record")
	// ErrBucketUnavailable means adopt could not read the manifest or the
	// old node's usage. Nothing changed.
	ErrBucketUnavailable = errors.New("tier: could not read the bucket")
)

// OwnedError is returned by Adopt without force for a database another node
// owns.
type OwnedError struct{ Node string }

func (e *OwnedError) Error() string { return "tier: database is owned by node " + e.Node }

// NodeUsageFunc returns the usage rows of database id in the meta backup of
// node; a node without a meta backup has none.
type NodeUsageFunc func(ctx context.Context, node, id string) ([]meta.Usage, error)

// Adopt takes ownership of database id and records it as offloaded, with
// the tokens and limits of its manifest; the first request restores it. It
// returns the generation of the ownership record this node now holds.
//
// Without force the record must say released; usage then comes from the
// release manifest, and the release point becomes the offload point the
// cold start verifies. With force the record may name another node, which
// the caller asserts is terminated; usage then comes from that node's last
// meta backup (nodeUsage), and no offload point is taken: the old node may
// have shipped writes after its last manifest. A database this node owns
// already is left as it is.
//
// The record is written before meta.db. If the meta.db change then fails,
// the record names this node and a retry finishes the adopt. A row this
// node holds for id, such as the tombstone of a database it gave away, is
// replaced and its local files removed. It runs under Manager.Exclusive, so
// no request opens the database meanwhile, and the id stays fenced until
// the row commits.
func (t *Tierer) Adopt(ctx context.Context, id string, force bool, nodeUsage NodeUsageFunc) (int64, error) {
	if t.o.Backups == nil {
		return 0, ErrBackupsDisabled
	}
	if t.o.NodeID == "" {
		return 0, errors.New("tier: adopt needs a node id")
	}
	if !meta.ValidID(id) {
		return 0, meta.ErrInvalidID
	}
	// Owned here already: answered without closing the database.
	local, lerr := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if lerr != nil && !errors.Is(lerr, meta.ErrNotFound) {
		return 0, lerr
	}
	o, _, found, err := t.readOwner(ctx, id)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrOwnerUnavailable, err)
	}
	if lerr == nil && t.ownsRow(o, found, local) {
		// Read outside Exclusive: the fence, if any, stays for the
		// ownership check of the next open.
		return o.Generation, nil
	}
	// The row here is not this node's: nothing of it may be uploaded, not
	// even by the final sync of the close below.
	wasFenced := t.o.Backups.Fenced(id)
	t.o.Backups.Fence(id)
	drain := func() {
		if t.o.Registry != nil {
			t.o.Registry.CloseDB(id)
		}
	}
	var gen int64
	var wrote bool
	err = t.o.Manager.ExclusiveDraining(ctx, id, drain, func() error {
		var err error
		gen, wrote, err = t.adoptHeld(ctx, id, force, nodeUsage)
		return err
	})
	if err != nil && !wrote && !wasFenced {
		// Nothing changed, and this process had confirmed the row ours
		// or it had none. A release that marked the row released
		// meanwhile keeps its fence.
		_, uerr := t.o.Backups.UnfenceIf(context.WithoutCancel(ctx), id, func() (bool, error) {
			d, err := t.o.Store.GetDatabaseIncludingDeleted(context.WithoutCancel(ctx), id)
			if errors.Is(err, meta.ErrNotFound) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			return d.PurgedAt != nil || (d.State != meta.StateReleased && !d.OwnedElsewhere), nil
		})
		if uerr != nil {
			slog.Warn("tier: fence of a refused adopt not lifted", "db", id, "error", uerr)
		}
	}
	return gen, err
}

// ownsRow reports whether the record o (found or not) says this node owns
// local, a row that is neither purged nor released, at its generation.
func (t *Tierer) ownsRow(o backup.Owner, found bool, local meta.Database) bool {
	return found && local.PurgedAt == nil && local.State != meta.StateReleased && o.Node == t.o.NodeID &&
		o.State == backup.OwnerOwned && o.Generation == local.OwnerGeneration
}

// adoptHeld is Adopt under Exclusive. wrote reports that the ownership
// record may name this node now.
func (t *Tierer) adoptHeld(ctx context.Context, id string, force bool, nodeUsage NodeUsageFunc) (gen int64, wrote bool, err error) {
	local, lerr := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if lerr != nil && !errors.Is(lerr, meta.ErrNotFound) {
		return 0, false, lerr
	}
	o, version, found, err := t.readOwner(ctx, id)
	if err != nil {
		return 0, false, fmt.Errorf("%w: %w", ErrOwnerUnavailable, err)
	}
	// What the record says decides the generation, the usage source and
	// whether the manifest's point can be trusted.
	var released, resume, reclaim bool
	var oldNode string
	switch {
	case lerr == nil && t.ownsRow(o, found, local):
		if err := t.liftFence(ctx, id, o.Generation); err != nil {
			return 0, false, err
		}
		return o.Generation, false, nil
	case lerr == nil && !found && local.PurgedAt == nil && local.State != meta.StateReleased && local.OwnerGeneration == 0:
		// A database from before ownership records, served here: the
		// ownership check gives it its record.
		if err := t.verifyOwner(ctx, local, true); err != nil {
			return 0, false, err
		}
		return 1, false, nil
	case found && o.State == backup.OwnerOwned && o.Node == t.o.NodeID && (lerr != nil || local.PurgedAt != nil):
		// The record names this node and no row does: an adopt whose
		// meta.db change failed. No release of it can be in flight, so
		// it is finished at that generation without a write.
		resume, gen = true, o.Generation
	case found && o.State == backup.OwnerOwned && o.Node == t.o.NodeID:
		// The record names this node, but the row here is a tombstone or
		// at another generation: a release of it may have a write of
		// "released" in flight, which could land later. The record is
		// replaced at the next generation, conditional on the version
		// just read, so that write fails, or the ownership check rejects
		// its lower generation. No point is taken.
		reclaim, gen = true, o.Generation+1
	case found && o.State == backup.OwnerReleased:
		released, gen = true, o.Generation+1
	case found:
		if !force {
			return 0, false, &OwnedError{Node: o.Node}
		}
		oldNode, gen = o.Node, o.Generation+1
	default:
		if !force {
			return 0, false, ErrNoOwnerRecord
		}
		gen = 1
	}
	m, err := t.readManifest(ctx, id)
	if err != nil {
		return 0, false, err
	}
	// Usage is read before the record is written, so a failure changes
	// nothing.
	usage := manifestUsage(m)
	if oldNode != "" {
		if nodeUsage == nil {
			return 0, false, fmt.Errorf("%w: no node usage source", ErrBucketUnavailable)
		}
		if usage, err = nodeUsage(ctx, oldNode, id); err != nil {
			return 0, false, fmt.Errorf("%w: usage of node %s: %w", ErrBucketUnavailable, oldNode, err)
		}
	}
	var point *meta.OffloadPoint
	if released && m.OffloadChecksum != nil {
		// The release wrote this manifest before marking the record
		// released, and fenced its prefix: it holds the released state.
		point = &meta.OffloadPoint{TXID: m.OffloadTXID, Checksum: *m.OffloadChecksum}
	}
	if !resume {
		if err := t.writeOwnerAdopted(ctx, id, gen, o, version, found); err != nil {
			if errors.Is(err, backup.ErrConflict) || errors.Is(err, backup.ErrExists) {
				return 0, false, fmt.Errorf("%w: %w", ErrOwnerConflict, err)
			}
			return 0, true, fmt.Errorf("%w: %w", ErrOwnerNotWritten, err)
		}
	}
	// The record names this node: from here on finish without ctx.
	wctx := context.WithoutCancel(ctx)
	d := meta.Database{
		ID: id, TenantID: m.TenantID, CreatedAt: m.CreatedAt, UpdatedAt: m.UpdatedAt, DeletedAt: m.DeletedAt,
		MaxSizeBytes: m.MaxSizeBytes, RowsReadQuota: m.RowsReadQuota, RowsWrittenQuota: m.RowsWrittenQuota,
		State: meta.StateOffloaded, OwnerGeneration: gen, Offload: point,
	}
	toks := make([]meta.Token, 0, len(m.Tokens))
	for _, mt := range m.Tokens {
		toks = append(toks, meta.Token{JTI: mt.JTI, DatabaseID: id, Access: mt.Access, CreatedAt: mt.CreatedAt, ExpiresAt: mt.ExpiresAt, RevokedAt: mt.RevokedAt})
	}
	if err := t.o.Store.Adopt(wctx, d, toks, usage); err != nil {
		// Still fenced; a retry finds the record naming this node.
		return 0, true, fmt.Errorf("record adopted database: %w", err)
	}
	if err := t.liftFence(wctx, id, gen); err != nil {
		// The row is this node's; the next open checks it again.
		slog.Warn("tier: fence of an adopted database not lifted; the next open checks it", "db", id, "error", err)
	}
	// Stale local backup state goes; the cold start seeds it from the
	// restore, and nothing uploads before then.
	if err := backup.ResetBackupState(wctx, t.o.Store, id, t.o.Now()); err != nil {
		slog.Warn("tier: reset backup state of an adopted database; the cold start seeds it", "db", id, "error", err)
	}
	t.removeFiles(id)
	// Store.Adopt flagged the manifest; the sweeper retries on failure.
	if err := t.o.Backups.WriteManifestOf(wctx, id); err != nil {
		slog.Warn("tier: write manifest after adopt; the sweeper retries", "db", id, "error", err)
	}
	slog.Info("tier: database adopted", "db", id, "generation", gen, "forced", oldNode != "" || !found, "from", oldNode, "reclaimed", reclaim)
	return gen, true, nil
}

// writeOwnerAdopted writes the ownership record of id as owned by this node
// at gen: a new record when found is false, else a replacement of o at
// version.
func (t *Tierer) writeOwnerAdopted(ctx context.Context, id string, gen int64, o backup.Owner, version string, found bool) error {
	ctx, cancel := context.WithTimeout(ctx, ownerTimeout)
	defer cancel()
	st := t.o.Backups.Store()
	n := backup.Owner{Node: t.o.NodeID, Generation: gen, State: backup.OwnerOwned}
	if !found {
		return backup.CreateOwner(ctx, st, id, n)
	}
	return backup.UpdateOwner(ctx, st, id, n, version)
}

// readManifest reads the manifest of id from the bucket.
func (t *Tierer) readManifest(ctx context.Context, id string) (backup.Manifest, error) {
	ctx, cancel := context.WithTimeout(ctx, ownerTimeout)
	defer cancel()
	m, err := backup.ReadManifest(ctx, t.o.Backups.Store(), id)
	switch {
	case errors.Is(err, backup.ErrNotExist):
		return m, ErrNotInBucket
	case err != nil:
		return m, fmt.Errorf("%w: manifest: %w", ErrBucketUnavailable, err)
	case m.ID != id:
		return m, fmt.Errorf("%w: manifest of %s names %q", ErrBucketUnavailable, id, m.ID)
	}
	return m, nil
}

func manifestUsage(m backup.Manifest) []meta.Usage {
	out := make([]meta.Usage, 0, len(m.Usage))
	for _, u := range m.Usage {
		out = append(out, meta.Usage{
			Month: u.Month, RowsRead: u.RowsRead, RowsWritten: u.RowsWritten,
			QuotaRowsRead: u.QuotaRowsRead, QuotaRowsWritten: u.QuotaRowsWritten, Active: u.Active,
		})
	}
	return out
}
