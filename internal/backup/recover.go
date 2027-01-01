package backup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/MunifTanjim/sqlite-server/internal/datadir"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// RecoverOptions configures Recover.
type RecoverOptions struct {
	Store Store
	// NodeID is the node whose databases are recovered.
	NodeID string
	// DataDir is the data directory of the new node; it must hold no meta.db.
	DataDir string
	// DeletedRetention is how long after deletion a database is still
	// recovered.
	DeletedRetention time.Duration
	// Now defaults to time.Now.
	Now func() time.Time
}

// RecoverReport lists what Recover did, each list in id order. Offloaded
// holds the databases of the node, marked offloaded: the first request
// restores each. Released holds the rows that are released tombstones:
// their ownership record names another node or says released, or the row
// was released already and not adopted back. Added holds the databases
// whose ownership record names the node that the meta backup lacked, or
// held as released at a lower generation; they are offloaded too. Skipped
// holds databases that were purged, are being purged, were deleted outside
// the retention window, or whose ownership record names the node but that
// have no manifest. Reconciled counts rows updated from a manifest newer
// than the row.
type RecoverReport struct {
	Offloaded, Released, Added, Skipped []string
	Reconciled                          int
}

// recoverReadConcurrency bounds the bucket reads Recover makes at once.
const recoverReadConcurrency = 16

// Recover rebuilds the meta database of node o.NodeID in an empty data
// directory, without downloading any database: from the node's meta backup,
// then from the ownership record of every database in the bucket and the
// manifests of those the node owns. It runs on a replacement host once the
// old node is confirmed terminated. Every database of the node is marked
// offloaded, without an offload point, since the old node may have shipped
// writes after its last meta backup; the first request restores it. Rows
// whose record names another node or says released become released
// tombstones, and so do rows of databases created with a record whose
// record and manifest are both gone (purged by their owner). Recover only
// reads the bucket. It fails, leaving nothing behind, when the bucket has no
// marker for the node (see NodeMarker) but the rebuilt meta database holds
// databases created with ownership records: the bucket is not the node's,
// or the credentials cannot see it. It holds the data directory lock throughout. On failure
// it removes the meta database it created, so Recover can run again.
func Recover(ctx context.Context, o RecoverOptions) (rep RecoverReport, err error) {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NodeID == "" {
		return rep, errors.New("recover: node id is required")
	}
	if err := mkdirAllSync(o.DataDir); err != nil {
		return rep, err
	}
	unlock, err := datadir.Lock(o.DataDir)
	if err != nil {
		return rep, fmt.Errorf("recover: %w", err)
	}
	defer func() {
		if uerr := unlock(); err == nil && uerr != nil {
			err = uerr
		}
	}()
	metaPath := filepath.Join(o.DataDir, "meta.db")
	if _, err := os.Stat(metaPath); err == nil {
		return rep, fmt.Errorf("recover: %s already exists; recovery needs an empty data directory", metaPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return rep, err
	}
	// The old node's marker is kept as it is: the server rewrites its
	// instance on its first start. Without it the server would refuse to
	// start on what Recover builds (see Service.StartNodeMarker).
	_, _, merr := ReadNodeMarker(ctx, o.Store, o.NodeID)
	if merr != nil && !errors.Is(merr, ErrNotExist) {
		return rep, fmt.Errorf("recover: read node marker: %w", merr)
	}
	noMarker := merr != nil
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

	items, err := recoverItems(ctx, o, ms)
	if err != nil {
		return rep, err
	}
	r := recoverer{o: o, ms: ms, rep: &rep, cutoff: o.Now().Add(-o.DeletedRetention)}
	for _, it := range items {
		if err := r.apply(ctx, it); err != nil {
			return rep, fmt.Errorf("recover: %s: %w", it.id, err)
		}
	}
	if noMarker {
		owned, err := ms.HasOwnedDatabases(ctx)
		if err != nil {
			return rep, err
		}
		if owned {
			return rep, fmt.Errorf("recover: node %s: %w", o.NodeID, ErrNoNodeMarker)
		}
	}
	for _, l := range [][]string{rep.Offloaded, rep.Released, rep.Added, rep.Skipped} {
		sort.Strings(l)
	}
	return rep, nil
}

// recoverItem is a database Recover decides on: its row in the meta backup
// (nil for none), its ownership record (found is false for none) and, when
// the database may be the node's, its manifest (nil for none).
type recoverItem struct {
	id       string
	row      *meta.Database
	owner    Owner
	found    bool
	manifest *Manifest
}

// recoverItems returns, in id order, every row of ms and every database in
// the bucket, with the ownership records and manifests Recover needs. Purged
// rows are left as they are, so their records are not read.
func recoverItems(ctx context.Context, o RecoverOptions, ms *meta.Store) ([]*recoverItem, error) {
	rows, err := ms.ListAllDatabases(ctx)
	if err != nil {
		return nil, fmt.Errorf("recover: list databases: %w", err)
	}
	byID := map[string]*recoverItem{}
	for i := range rows {
		byID[rows[i].ID] = &recoverItem{id: rows[i].ID, row: &rows[i]}
	}
	ids, err := o.Store.ListDirs(ctx, "dbs/")
	if err != nil {
		return nil, fmt.Errorf("recover: list databases in the bucket: %w", err)
	}
	for _, id := range ids {
		if _, ok := byID[id]; !ok && meta.ValidID(id) {
			byID[id] = &recoverItem{id: id}
		}
	}
	items := make([]*recoverItem, 0, len(byID))
	for _, it := range byID {
		items = append(items, it)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].id < items[j].id })

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(recoverReadConcurrency)
	for _, it := range items {
		if it.row != nil && it.row.PurgedAt != nil {
			continue
		}
		g.Go(func() error { return it.read(gctx, o.Store, o.NodeID) })
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return items, nil
}

// read reads the ownership record of it and, if the database may be node's,
// its manifest. For a released row the manifest is read only when the
// record names node at a later generation: adopted back after the meta
// backup.
func (it *recoverItem) read(ctx context.Context, st Store, node string) error {
	o, _, err := ReadOwner(ctx, st, it.id)
	switch {
	case errors.Is(err, ErrNotExist):
	case err != nil:
		return fmt.Errorf("recover: read owner of %s: %w", it.id, err)
	default:
		it.owner, it.found = o, true
	}
	switch {
	case it.recordGone():
		// Read to tell a purge (manifest gone too) from a lost record.
	case !it.ownedHere(node):
		return nil
	case it.row != nil && it.row.State == meta.StateReleased:
		if !it.readopted(node) {
			return nil
		}
	case it.row != nil && it.row.PurgeStartedAt != nil:
		return nil
	}
	m, err := ReadManifest(ctx, st, it.id)
	switch {
	case errors.Is(err, ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("recover: %w", err)
	case m.ID != it.id:
		return fmt.Errorf("recover: manifest of %s names %q", it.id, m.ID)
	}
	it.manifest = &m
	return nil
}

// recordGone reports whether it has no ownership record although its row,
// live and not being purged, was created with one.
func (it *recoverItem) recordGone() bool {
	return !it.found && it.row != nil && it.row.PurgedAt == nil && it.row.PurgeStartedAt == nil &&
		it.row.State != meta.StateReleased && it.row.OwnerGeneration > 0
}

// ownedHere reports whether it is node's: its ownership record names node
// as owner, or it has none and its row is from before ownership records
// (generation 0); the server's ownership check then creates the record.
func (it *recoverItem) ownedHere(node string) bool {
	if it.found {
		return it.owner.Node == node && it.owner.State == OwnerOwned
	}
	return it.row != nil && it.row.OwnerGeneration == 0
}

// readopted reports whether the released row of it was adopted back onto
// node after the meta backup: its record names node as owner at a
// generation above the row's.
func (it *recoverItem) readopted(node string) bool {
	return it.found && it.owner.Node == node && it.owner.State == OwnerOwned && it.owner.Generation > it.row.OwnerGeneration
}

type recoverer struct {
	o      RecoverOptions
	ms     *meta.Store
	rep    *RecoverReport
	cutoff time.Time
}

// apply records in meta.db what the bucket says about it.
func (r *recoverer) apply(ctx context.Context, it *recoverItem) error {
	node := r.o.NodeID
	switch {
	case it.row == nil:
		if !it.found || !it.ownedHere(node) {
			return nil // another node's database
		}
		if it.manifest == nil {
			slog.Warn("recover: database owned by this node has no manifest; skipped", "db", it.id)
			r.rep.Skipped = append(r.rep.Skipped, it.id)
			return nil
		}
		return r.add(ctx, it)
	case it.row.PurgedAt != nil:
		r.rep.Skipped = append(r.rep.Skipped, it.id)
		return nil
	case it.row.State == meta.StateReleased:
		if it.readopted(node) && it.manifest != nil {
			// Released here, then adopted back after the meta backup.
			return r.add(ctx, it)
		}
		if it.readopted(node) {
			slog.Warn("recover: database adopted back onto this node has no manifest; kept released", "db", it.id)
		}
		r.rep.Released = append(r.rep.Released, it.id)
		return nil
	case it.found && it.owner.Node == node && it.owner.State == OwnerOwned:
		if err := r.ms.SetOwnerGeneration(ctx, it.id, it.owner.Generation); err != nil {
			return err
		}
	case it.found && it.owner.Node == node:
		// Released by this node after its last meta backup.
		if err := r.ms.SetOwnerGeneration(ctx, it.id, it.owner.Generation); err != nil {
			return err
		}
		return r.tombstone(ctx, it.id, false, false)
	case it.found:
		return r.tombstone(ctx, it.id, true, false)
	case it.row.PurgeStartedAt != nil:
		// The purge deleted the record; the server resumes it.
		r.rep.Skipped = append(r.rep.Skipped, it.id)
		return nil
	case it.row.OwnerGeneration > 0 && it.manifest == nil:
		// Created with a record that is gone, and its manifest is gone
		// too: the node that owned it purged it. The row never writes
		// that record again.
		return r.tombstone(ctx, it.id, true, true)
	case it.row.OwnerGeneration > 0:
		// The record is gone but the manifest is not: nothing confirms a
		// purge. Recovered as the node's; the server's ownership check
		// keeps it fenced, and its cold start refused, while the record
		// stays absent.
		slog.Warn("recover: database has a manifest but no ownership record; recovered as this node's, its cold start waits for the record", "db", it.id)
	}
	// The node's database, in the meta backup.
	if it.row.PurgeStartedAt != nil {
		r.rep.Skipped = append(r.rep.Skipped, it.id)
		return nil
	}
	if err := r.reconcile(ctx, it); err != nil {
		return err
	}
	d, err := r.ms.GetDatabaseIncludingDeleted(ctx, it.id)
	if err != nil {
		return err
	}
	if d.DeletedAt != nil && d.DeletedAt.Before(r.cutoff) {
		r.rep.Skipped = append(r.rep.Skipped, it.id)
		return nil
	}
	if err := r.ms.MarkRecoveredOffloaded(ctx, it.id); err != nil {
		return err
	}
	return r.offloaded(ctx, it.id)
}

// reconcile updates the row of it from its manifest: limits and deleted
// state when the manifest is newer, and the manifest's tokens and
// revocations, which token changes store before they are acknowledged.
func (r *recoverer) reconcile(ctx context.Context, it *recoverItem) error {
	m := it.manifest
	if m == nil {
		return nil
	}
	d := manifestDatabase(*m)
	ok, err := r.ms.ApplyManifest(ctx, d)
	if err != nil {
		return fmt.Errorf("apply manifest: %w", err)
	}
	if ok {
		r.rep.Reconciled++
	}
	if err := r.ms.MergeTokens(ctx, it.id, ManifestTokens(*m)); err != nil {
		return fmt.Errorf("merge manifest tokens: %w", err)
	}
	return nil
}

// add records the node's database it from its manifest: missing from the
// meta backup, or a released row there that was adopted back. Store.Adopt
// replaces such a row. A manifest deleted outside the retention window is
// skipped, as such rows in the meta backup are.
func (r *recoverer) add(ctx context.Context, it *recoverItem) error {
	m := it.manifest
	if m.DeletedAt != nil && m.DeletedAt.Before(r.cutoff) {
		r.rep.Skipped = append(r.rep.Skipped, it.id)
		return nil
	}
	d := manifestDatabase(*m)
	d.State, d.OwnerGeneration = meta.StateOffloaded, it.owner.Generation
	usage := m.UsageRows()
	if len(usage) == 0 {
		// Only a release manifest carries usage; for a forced adopt the
		// previous owner is not known here.
		slog.Warn("recover: database added without usage rows; its previous owner is unknown", "db", it.id)
	}
	if err := r.ms.Adopt(ctx, d, ManifestTokens(*m), usage); err != nil {
		return fmt.Errorf("add database: %w", err)
	}
	r.rep.Added = append(r.rep.Added, it.id)
	return r.offloaded(ctx, it.id)
}

func (r *recoverer) offloaded(ctx context.Context, id string) error {
	if err := ResetBackupState(ctx, r.ms, id, r.o.Now()); err != nil {
		return err
	}
	r.rep.Offloaded = append(r.rep.Offloaded, id)
	return nil
}

func (r *recoverer) tombstone(ctx context.Context, id string, ownedElsewhere, ownerAbsent bool) error {
	if err := r.ms.MarkTombstone(ctx, id, ownedElsewhere, ownerAbsent); err != nil {
		return err
	}
	r.rep.Released = append(r.rep.Released, id)
	return nil
}

// manifestDatabase returns the database row m describes.
func manifestDatabase(m Manifest) meta.Database {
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
	return d
}

// ManifestTokens returns the token rows m carries.
func ManifestTokens(m Manifest) []meta.Token {
	toks := make([]meta.Token, 0, len(m.Tokens))
	for _, t := range m.Tokens {
		toks = append(toks, meta.Token{JTI: t.JTI, DatabaseID: m.ID, Access: t.Access, CreatedAt: t.CreatedAt, ExpiresAt: t.ExpiresAt, RevokedAt: t.RevokedAt})
	}
	return toks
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
	if err := writeFileAtomic(path, path+".download", rc); err != nil {
		return fmt.Errorf("recover: download meta database: %w", err)
	}
	return nil
}
