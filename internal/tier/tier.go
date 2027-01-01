// Package tier offloads idle databases to the backup bucket and removes
// their local files, and restores an offloaded database on its first
// request (a cold start).
package tier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/metrics"
)

var (
	// ErrOffloaded is returned by Prepare for an offloaded database: it must
	// be restored by Ensure before it opens.
	ErrOffloaded = errors.New("tier: database is offloaded")
	// ErrColdStartPending is returned by Ensure when its context ends before
	// the restore finishes; the restore goes on. Exclude returns it while a
	// cold start of the id is in flight.
	ErrColdStartPending = errors.New("tier: cold start in progress")
	// ErrBusy is returned by Ensure while Exclude holds the id.
	ErrBusy = errors.New("tier: database is busy")
	// ErrRestoreMismatch means a cold start restored a different state from
	// the one the offload recorded.
	ErrRestoreMismatch = errors.New("tier: restored database does not match the offload point")
	// ErrReleased means the database is owned by another node.
	ErrReleased = errors.New("tier: database is released")
	// ErrBackupsDisabled means offload is impossible without backups.
	ErrBackupsDisabled = errors.New("tier: backups are disabled")
)

// caughtUpPoll is how often prepareOffload checks whether the replicator caught up.
const caughtUpPoll = 10 * time.Millisecond

// sweepOffloadTimeout bounds each offload of a sweep, so stalled storage
// cannot hold up the sweep forever. A variable so tests can change it.
var sweepOffloadTimeout = 10 * time.Minute

// beforeMark, when set, is called just before the row is marked offloaded.
// It is nil in production.
var beforeMark func(id string)

// afterPrepareOpen, when set, is called by prepareOffload once it holds its
// internal handle. It is nil in production.
var afterPrepareOpen func(id string)

// beforeMarkRestored, when set, is called by a cold start after the restored
// file is in place and the backup state seeded, just before the row is
// marked active. It is nil in production.
var beforeMarkRestored func(id string)

// coldStartTimeout bounds one cold start's restore, so stalled storage
// cannot keep the id unavailable forever. A variable so tests can change it.
var coldStartTimeout = 10 * time.Minute

// sweepLimit is the most candidates one sweep considers.
const sweepLimit = 1000

// Options configures a Tierer. Backups is nil when backups are disabled;
// Offload, Sweep and Ensure then do nothing but fail or return. BucketStore,
// Engine and RestoreConcurrency are for cold starts; NodeID names this node in
// the ownership records Release writes.
type Options struct {
	Store       *meta.Store
	Backups     *backup.Service
	Manager     *dbmanager.Manager
	Registry    *hrana.Registry
	BucketStore backup.Store
	Engine      engine.Engine
	DataDir     string
	// OffloadAfter is how long a database may go unopened before Sweep
	// offloads it; 0 disables Sweep.
	OffloadAfter time.Duration
	// Concurrency bounds the offloads one Sweep runs at once; default 4.
	Concurrency int
	// RestoreConcurrency is the number of range requests a cold start's
	// restore keeps in flight; default 8.
	RestoreConcurrency int
	NodeID             string
	// Now defaults to time.Now.
	Now func() time.Time
	// Metrics may be nil.
	Metrics *metrics.Metrics
	// OpenOptions returns the options to open database d with, as for a
	// client request; nil opens with ManualCheckpoint only. Offload uses it
	// to open a database that has no clean stop.
	OpenOptions func(d meta.Database) engine.OpenOptions
}

// Tierer offloads databases, restores them on their first request and
// records when each was last used.
type Tierer struct {
	o Options

	mu sync.Mutex
	// touches holds the last-use times not yet written to meta.db.
	touches map[string]time.Time
	// flights holds the cold starts in progress, by id.
	flights map[string]*flight
	// held counts the Exclude calls running, by id.
	held map[string]int
	// ownerFailures holds the time of the last failed ownership check, by
	// id, until a check passes; rechecks the ids a background check runs
	// for. See CheckOwner.
	ownerFailures map[string]time.Time
	rechecks      map[string]bool
	closed        bool
	// healDone is closed when the goroutine StartHealing started ends.
	healDone chan struct{}

	// ctx is the context of every cold start; Close cancels it and waits
	// for wg.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	coldStarts, coldStartFailures, coldStartRefusals atomic.Uint64
	offloads, offloadFailures                        atomic.Uint64
}

// flight is one cold start; err is valid once done is closed.
type flight struct {
	done chan struct{}
	err  error
}

// Stats are the Tierer's counters since New. ColdStartFailures counts
// restores that ran and failed; ColdStartRefusals counts cold starts that
// did not run a restore, because another operation held the id or the row
// was deleted or could not be read. OffloadFailures counts offloads that
// started and failed, not ones refused or cut short by cancellation.
type Stats struct {
	ColdStarts, ColdStartFailures, ColdStartRefusals uint64
	Offloads, OffloadFailures                        uint64
}

func (t *Tierer) Stats() Stats {
	return Stats{
		ColdStarts:        t.coldStarts.Load(),
		ColdStartFailures: t.coldStartFailures.Load(),
		ColdStartRefusals: t.coldStartRefusals.Load(),
		Offloads:          t.offloads.Load(),
		OffloadFailures:   t.offloadFailures.Load(),
	}
}

func New(o Options) *Tierer {
	if o.Concurrency <= 0 {
		o.Concurrency = 4
	}
	if o.RestoreConcurrency <= 0 {
		o.RestoreConcurrency = 8
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.OpenOptions == nil {
		o.OpenOptions = func(meta.Database) engine.OpenOptions {
			return engine.OpenOptions{ManualCheckpoint: true}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &Tierer{
		o: o, touches: map[string]time.Time{},
		flights: map[string]*flight{}, held: map[string]int{},
		ownerFailures: map[string]time.Time{}, rechecks: map[string]bool{},
		ctx: ctx, cancel: cancel,
	}
	if o.Backups != nil {
		t.wg.Add(1)
		go t.recheckLoop()
	}
	return t
}

// Close cancels the cold starts in progress and waits for them to end. A
// cancelled cold start leaves the row offloaded and no local files. Later
// Ensures return dbmanager.ErrClosed. Close must run before the manager and
// the meta store close.
func (t *Tierer) Close() {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	t.cancel()
	t.wg.Wait()
}

// Enabled reports whether Sweep offloads anything.
func (t *Tierer) Enabled() bool { return t.o.OffloadAfter > 0 && t.o.Backups != nil }

// Touch records that database id was used now; it is the database
// manager's OnUse hook. The time is kept in memory until FlushTouches.
func (t *Tierer) Touch(id string) {
	now := t.o.Now()
	t.mu.Lock()
	if now.After(t.touches[id]) {
		t.touches[id] = now
	}
	t.mu.Unlock()
}

// FlushTouches writes the pending last-use times in one transaction. On
// error they are kept for the next flush.
func (t *Tierer) FlushTouches(ctx context.Context) error {
	t.mu.Lock()
	batch := t.touches
	t.touches = map[string]time.Time{}
	t.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}
	err := t.o.Store.TouchLastUsedMany(ctx, batch)
	if err != nil {
		t.mu.Lock()
		for id, at := range batch {
			if at.After(t.touches[id]) {
				t.touches[id] = at
			}
		}
		t.mu.Unlock()
	}
	return err
}

// pendingTouch returns the unflushed last-use time of id, if any.
func (t *Tierer) pendingTouch(id string) (time.Time, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	at, ok := t.touches[id]
	return at, ok
}

// Prepare refuses to open an offloaded database, deleted or not, which
// would otherwise open as an empty one, and a released one, which another
// node owns. It is the database manager's Prepare hook: the state changes
// only under Exclusive, so no open can race the change. The caller restores
// an offloaded database with Ensure and acquires it again.
//
// It also runs the ownership check (see CheckOwner) before the database
// opens, so before its replicator starts and before anything of it is
// uploaded. A record that takes the database from this node makes it a
// tombstone and returns ErrNotOnNode. A record that cannot be read lets the
// database open for reads, still fenced, so its writes are refused once
// their backup lag passes --max-unsynced; Ensure retries the check.
func (t *Tierer) Prepare(ctx context.Context, id string) error {
	// Without cancellation: the result is shared by every Acquire waiting
	// on this open, so one caller's cancellation must not fail the others.
	// Deleted rows are read too: an offloaded row deleted after a request
	// read it must still be refused.
	ctx = context.WithoutCancel(ctx)
	d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if errors.Is(err, meta.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	switch d.State {
	case meta.StateOffloaded:
		return ErrOffloaded
	case meta.StateReleased:
		return ErrReleased
	}
	// Held: nothing has the database open while it opens, and Exclusive
	// waits for the open to finish.
	if err := t.verifyOwner(ctx, d, true); err != nil && !errors.Is(err, ErrOwnerUnchecked) {
		return err
	}
	return nil
}

// Offload snapshots database id to the bucket, verifies the stored copy,
// marks the row offloaded and deletes the local files. A failure before the
// row is marked leaves the database local and active. Offloading an
// offloaded database is a no-op.
func (t *Tierer) Offload(ctx context.Context, id string) error {
	return t.offload(ctx, id, time.Time{})
}

// offload is Offload. With a non-zero idleBefore, as from Sweep, a database
// used at or after idleBefore is skipped.
func (t *Tierer) offload(ctx context.Context, id string, idleBefore time.Time) error {
	if t.o.Backups == nil {
		return ErrBackupsDisabled
	}
	d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		return err
	}
	if done, err := checkRow(d); done || err != nil {
		if done && t.coldStarting(id) {
			// Offloaded now, but about to be active again.
			return dbmanager.ErrUnavailable
		}
		return err
	}
	if !idleBefore.IsZero() && t.usedSince(d, idleBefore) {
		return nil
	}
	if err := t.prepareOffload(ctx, d); err != nil {
		return t.countOffloadFailure(ctx, err)
	}
	// The drain below closes every stream of the database. A sweep must
	// not cut off a client that opened it after the listing: such a
	// database is in use, not idle. (An admin offload is forced.)
	if !idleBefore.IsZero() && (t.o.Manager.ClientOpen(id) || t.usedSince(d, idleBefore)) {
		slog.Info("tier: database opened since the sweep listed it; not offloaded", "db", id)
		return nil
	}
	return t.o.Manager.ExclusiveDraining(ctx, id, t.drain(id), func() error {
		// Read again: the row may have changed while the database closed.
		d, err := t.o.Store.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			return err
		}
		if done, err := checkRow(d); done || err != nil {
			return err
		}
		if !idleBefore.IsZero() && t.usedSince(d, idleBefore) {
			slog.Info("tier: database used since the sweep listed it; not offloaded", "db", id)
			return nil
		}
		return t.countOffloadFailure(ctx, t.offloadClosed(ctx, id))
	})
}

// countOffloadFailure counts err as a failed offload unless it is nil, a
// refusal because another operation holds the id or the manager is closed,
// a database the ownership check found owned elsewhere, or a cancellation.
func (t *Tierer) countOffloadFailure(ctx context.Context, err error) error {
	if err != nil && !errors.Is(err, dbmanager.ErrUnavailable) && !errors.Is(err, dbmanager.ErrClosed) && !errors.Is(err, ErrNotOnNode) && ctx.Err() == nil {
		t.offloadFailures.Add(1)
	}
	return err
}

// prepareOffload brings database d to a clean stop when its backup state has none:
// after a stop whose final sync failed, or when it was never opened. It
// opens d through the manager, so the replicator recovers or starts its
// chain as on any open, and waits until the replicator has caught up or its
// sync failed. The close, with its final sync, is left to the caller's
// ExclusiveDraining, which cannot run while the database is opened here.
// A database with a backup but no local file is left alone: opening it
// would create an empty one.
func (t *Tierer) prepareOffload(ctx context.Context, d meta.Database) error {
	st, err := t.o.Store.GetBackupState(ctx, d.ID)
	if err != nil {
		return fmt.Errorf("read backup state: %w", err)
	}
	if st.Chain > 0 && st.CleanChecksum != nil {
		return nil
	}
	if st.Chain > 0 && !hasFile(filepath.Join(dbmanager.DBDir(t.o.DataDir, d.ID), "data.db")) {
		return fmt.Errorf("tier: %s has a backup but no local file", d.ID)
	}
	// Internal: neither this open nor its close is a use. A client that
	// acquires the database meanwhile makes the close a use, which the
	// check under Exclusive then sees.
	h, err := t.o.Manager.AcquireInternal(ctx, d.ID, t.o.OpenOptions(d))
	if err != nil {
		return err
	}
	defer h.Release()
	if afterPrepareOpen != nil {
		afterPrepareOpen(d.ID)
	}
	tick := time.NewTicker(caughtUpPoll)
	defer tick.Stop()
	for !t.o.Backups.CaughtUp(d.ID) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	return nil
}

func hasFile(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.Size() > 0
}

// checkRow reports whether d needs no offload (it is offloaded), or an error
// when it cannot be offloaded.
func checkRow(d meta.Database) (done bool, err error) {
	switch {
	case d.DeletedAt != nil || d.PurgedAt != nil:
		return false, meta.ErrNotFound
	case d.State == meta.StateReleased:
		return false, ErrReleased
	case d.State == meta.StateOffloaded:
		return true, nil
	}
	return false, nil
}

// usedSince reports whether d was used at or after at, by its row or a
// pending touch.
func (t *Tierer) usedSince(d meta.Database, at time.Time) bool {
	if p, ok := t.pendingTouch(d.ID); ok && !p.Before(at) {
		return true
	}
	return d.LastUsedAt != nil && !d.LastUsedAt.Before(at)
}

// snapshotClosed snapshots the closed database id at its current TXID and
// returns the point the snapshot holds. SnapshotClosed reads the stored copy
// back and fails unless its checksum equals the local file's, which cannot
// change while the caller holds id exclusively.
func (t *Tierer) snapshotClosed(ctx context.Context, id string) (meta.OffloadPoint, error) {
	path := filepath.Join(dbmanager.DBDir(t.o.DataDir, id), "data.db")
	if !hasFile(path) {
		return meta.OffloadPoint{}, fmt.Errorf("tier: %s has no local file", id)
	}
	txid, sum, err := t.o.Backups.SnapshotClosed(ctx, id)
	if err != nil {
		return meta.OffloadPoint{}, err
	}
	return meta.OffloadPoint{TXID: txid, Checksum: sum}, nil
}

// offloadClosed runs the offload steps on the closed database id.
func (t *Tierer) offloadClosed(ctx context.Context, id string) error {
	// A database not checked since the start may belong to another node:
	// nothing is uploaded before the check passes.
	if err := t.CheckOwnerHeld(ctx, id); err != nil {
		return err
	}
	p, err := t.snapshotClosed(ctx, id)
	if err != nil {
		return err
	}
	txid := p.TXID
	if err := t.o.Backups.WriteOffloadManifest(ctx, id, p); err != nil {
		return fmt.Errorf("write manifest: %w", err)
	}
	if beforeMark != nil {
		beforeMark(id)
	}
	if err := t.o.Store.MarkOffloaded(ctx, id, p); err != nil {
		// The stored manifest has the point, but the row is not offloaded;
		// rewrite it from the row. The sweeper retries a failure.
		wctx := context.WithoutCancel(ctx)
		if perr := t.o.Store.MarkManifestPending(wctx, id); perr != nil {
			slog.Error("tier: flag manifest after a failed offload", "db", id, "error", perr)
		} else if werr := t.o.Backups.WriteManifestOf(wctx, id); werr != nil {
			slog.Warn("tier: rewrite manifest after a failed offload; the sweeper retries", "db", id, "error", werr)
		}
		return fmt.Errorf("mark offloaded: %w", err)
	}
	// The row is offloaded: a failure from here on leaves files that
	// CleanLeftovers deletes at the next start.
	if err := backup.RemoveDir(dbmanager.DBDir(t.o.DataDir, id)); err != nil {
		slog.Error("tier: database offloaded; local files not removed, the next start removes them", "db", id, "error", err)
	}
	// MarkOffloaded flagged the manifest; the sweeper retries on failure.
	if err := t.o.Backups.WriteManifestOf(context.WithoutCancel(ctx), id); err != nil {
		slog.Warn("tier: write manifest after offload; the sweeper retries", "db", id, "error", err)
	}
	t.offloads.Add(1)
	slog.Info("tier: database offloaded", "db", id, "txid", txid)
	return nil
}

// Sweep offloads, Concurrency at a time, up to sweepLimit active databases
// unused for OffloadAfter, skipping open ones. Pending touches are written
// first, so a database just used is not taken for idle. Offload failures
// are logged, not returned; the next sweep retries them.
func (t *Tierer) Sweep(ctx context.Context) error {
	if !t.Enabled() {
		return nil
	}
	if err := t.FlushTouches(ctx); err != nil {
		return fmt.Errorf("tier: flush last-use times: %w", err)
	}
	idleBefore := t.o.Now().Add(-t.o.OffloadAfter)
	ids, err := t.o.Store.ListOffloadCandidates(ctx, idleBefore, sweepLimit)
	if err != nil {
		return fmt.Errorf("tier: list offload candidates: %w", err)
	}
	open := map[string]bool{}
	for _, id := range t.o.Manager.OpenIDs() {
		open[id] = true
	}
	sem := make(chan struct{}, t.o.Concurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var offloaded, failed int
	for _, id := range ids {
		if open[id] {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			ok := t.sweepOne(ctx, id, idleBefore)
			mu.Lock()
			if ok {
				offloaded++
			} else {
				failed++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if offloaded > 0 || failed > 0 {
		slog.Info("tier: sweep done", "candidates", len(ids), "offloaded", offloaded, "failed", failed)
	}
	return nil
}

// sweepOne offloads id for Sweep and reports whether it did not fail.
func (t *Tierer) sweepOne(ctx context.Context, id string, idleBefore time.Time) bool {
	octx, cancel := context.WithTimeout(ctx, sweepOffloadTimeout)
	defer cancel()
	err := t.offload(octx, id, idleBefore)
	switch {
	case err == nil:
		return true
	case errors.Is(err, dbmanager.ErrUnavailable):
		// Held by a restore, purge or another offload.
		return true
	case errors.Is(err, ErrNotOnNode):
		slog.Info("tier: database is owned by another node; kept as a tombstone, not offloaded", "db", id)
		return true
	case ctx.Err() != nil:
		return true
	}
	slog.Warn("tier: offload failed; the database stays local", "db", id, "error", err)
	return false
}

// drain returns the drain function for an exclusive hold of id: it closes
// the database's client sessions.
func (t *Tierer) drain(id string) func() {
	return func() {
		if t.o.Registry != nil {
			t.o.Registry.CloseDB(id)
		}
	}
}

// localDBDirs returns the names in the directory of database directories
// under dataDir, none when it does not exist.
func localDBDirs(dataDir string) (map[string]bool, error) {
	entries, err := os.ReadDir(filepath.Join(dataDir, "dbs"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool, len(entries))
	for _, e := range entries {
		names[e.Name()] = true
	}
	return names, nil
}

// CleanLeftovers runs at startup, before the server serves. It deletes the
// local files of offloaded and released databases, left by a crash between
// marking the row and removing them, and the temporary files of crashed
// restores in every database directory. It never deletes the files of an
// active row, nor those of a tombstone whose ownership record was gone
// (meta.Database.OwnerAbsent): those stay for an operator, or for
// HealTombstones.
func (t *Tierer) CleanLeftovers(ctx context.Context) error {
	dbs, err := t.o.Store.ListAllDatabases(ctx)
	if err != nil {
		return fmt.Errorf("tier: list databases: %w", err)
	}
	// One listing of the database directories instead of a stat per row;
	// if it fails for another reason than a missing directory, each row is
	// stat'ed as before.
	local, lerr := localDBDirs(t.o.DataDir)
	var errs []error
	for _, d := range dbs {
		if d.State != meta.StateOffloaded && d.State != meta.StateReleased {
			continue
		}
		dir := dbmanager.DBDir(t.o.DataDir, d.ID)
		if lerr == nil {
			if !local[d.ID] {
				continue
			}
		} else if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			continue
		}
		if d.State == meta.StateReleased && d.OwnerAbsent {
			slog.Warn("tier: kept the local files of a database whose ownership record was gone; the database is restored if its record names this node again, otherwise remove them by hand once checked", "db", d.ID, "dir", dir)
			continue
		}
		if err := backup.RemoveDir(dir); err != nil {
			errs = append(errs, fmt.Errorf("remove %s: %w", dir, err))
			continue
		}
		slog.Info("tier: removed files of a database that is not local", "db", d.ID, "state", d.State)
	}
	leftovers, err := filepath.Glob(filepath.Join(t.o.DataDir, "dbs", "*", "restore-*"))
	if err != nil {
		return err
	}
	dirs := map[string]bool{}
	for _, p := range leftovers {
		if fi, err := os.Lstat(p); err != nil || !fi.Mode().IsRegular() {
			continue
		}
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
			continue
		}
		dirs[filepath.Dir(p)] = true
		slog.Info("tier: removed a restore leftover", "path", p)
	}
	for dir := range dirs {
		if err := backup.SyncDir(dir); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
