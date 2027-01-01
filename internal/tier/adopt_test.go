package tier

import (
	"context"
	"errors"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// releasedByOther makes id a database another node released: its manifest,
// backup and released record are in the bucket, and this node has no row.
func (f *fixture) releasedByOther(id string, n int) uint64 {
	f.t.Helper()
	f.owned(id, n)
	txid, err := f.tier.Release(f.ctx, id, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	f.setOwner(id, backup.Owner{Node: "node-b", Generation: 1, State: backup.OwnerReleased})
	f.dropRow(id)
	return txid
}

// dropRow removes id's row, as on a node that never held it.
func (f *fixture) dropRow(id string) {
	f.t.Helper()
	f.backups.Unfence(id)
	if err := f.meta.Adopt(f.ctx, meta.Database{ID: id, State: meta.StateOffloaded}, nil, nil); err != nil {
		f.t.Fatal(err)
	}
	if err := f.meta.DeleteDatabase(f.ctx, id, f.clock.now()); err != nil {
		f.t.Fatal(err)
	}
	if err := f.meta.MarkPurged(f.ctx, id, f.clock.now()); err != nil {
		f.t.Fatal(err)
	}
}

func noUsage(context.Context, string, string) ([]meta.Usage, error) { return nil, nil }

func TestAdoptReleased(t *testing.T) {
	f := releaseFixture(t)
	txid := f.releasedByOther("a", 3)
	gen, err := f.tier.Adopt(f.ctx, "a", false, nil)
	if err != nil || gen != 2 {
		t.Fatalf("adopt: %d, %v", gen, err)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 2, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v", o)
	}
	d := f.row("a")
	if d.State != meta.StateOffloaded || d.OwnerGeneration != 2 || d.Offload == nil || d.Offload.TXID != txid || d.PurgedAt != nil || d.DeletedAt != nil {
		t.Fatalf("row %+v", d)
	}
	if f.backups.Fenced("a") {
		t.Fatal("adopted database fenced")
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h := f.acquire("a")
	if n := f.count(h); n != 3 {
		t.Fatalf("%d rows", n)
	}
	h.Release()
	// Owned here: a no-op that leaves the database open.
	reads := f.ownerReads()
	h = f.acquire("a")
	defer h.Release()
	if gen, err := f.tier.Adopt(f.ctx, "a", true, nil); err != nil || gen != 2 {
		t.Fatalf("second adopt: %d, %v", gen, err)
	}
	if len(f.mgr.OpenIDs()) != 1 || reads.Load() != 1 {
		t.Fatalf("open %v, %d owner reads", f.mgr.OpenIDs(), reads.Load())
	}
}

func TestAdoptRefusalsChangeNothing(t *testing.T) {
	f := releaseFixture(t)
	f.owned("o", 1)
	if err := f.meta.MarkManifestPending(f.ctx, "o"); err != nil {
		t.Fatal(err)
	}
	if err := f.backups.WriteManifestOf(f.ctx, "o"); err != nil {
		t.Fatal(err)
	}
	f.setOwner("o", backup.Owner{Node: "node-b", Generation: 4, State: backup.OwnerOwned})
	f.dropRow("o")
	before := f.bucket()

	var owned *OwnedError
	if _, err := f.tier.Adopt(f.ctx, "o", false, noUsage); !errors.As(err, &owned) || owned.Node != "node-b" {
		t.Fatalf("without force: %v", err)
	}
	failing := func(context.Context, string, string) ([]meta.Usage, error) { return nil, errors.New("download failed") }
	if _, err := f.tier.Adopt(f.ctx, "o", true, failing); !errors.Is(err, ErrBucketUnavailable) {
		t.Fatalf("usage failure: %v", err)
	}
	if _, err := f.tier.Adopt(f.ctx, "missing", true, noUsage); !errors.Is(err, ErrNotInBucket) {
		t.Fatalf("no manifest: %v", err)
	}
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
	if d := f.row("o"); d.PurgedAt == nil {
		t.Fatalf("row changed: %+v", d)
	}
	if f.backups.Fenced("missing") {
		t.Fatal("refused adopt left a fence")
	}
}

// The record changes between the read and the write: 409, nothing changed.
func TestAdoptOwnerConflict(t *testing.T) {
	f := releaseFixture(t)
	f.releasedByOther("a", 1)
	hook := func(key string) {
		if key == backup.OwnerKey("a") {
			o, v, err := backup.ReadOwner(f.ctx, f.store.Store, "a")
			if err == nil {
				o.Node, o.Generation, o.State = "node-c", 2, backup.OwnerOwned
				err = backup.UpdateOwner(f.ctx, f.store.Store, "a", o, v)
			}
			if err != nil {
				t.Error(err)
			}
		}
	}
	f.store.putHook.Store(&hook)
	_, err := f.tier.Adopt(f.ctx, "a", false, nil)
	f.store.putHook.Store(nil)
	if !errors.Is(err, ErrOwnerConflict) {
		t.Fatalf("got %v", err)
	}
	if d := f.row("a"); d.PurgedAt == nil {
		t.Fatalf("row changed: %+v", d)
	}
}

// The record write fails with an unknown outcome; the retry finishes the
// adopt whether or not the write landed.
func TestAdoptOwnerWriteFailureThenRetry(t *testing.T) {
	f := releaseFixture(t)
	f.releasedByOther("a", 2)
	suffix := "/owner.json"
	f.store.failSuffix.Store(&suffix)
	if _, err := f.tier.Adopt(f.ctx, "a", false, nil); !errors.Is(err, ErrOwnerNotWritten) {
		t.Fatalf("got %v", err)
	}
	f.store.failSuffix.Store(nil)
	if gen, err := f.tier.Adopt(f.ctx, "a", false, nil); err != nil || gen != 2 {
		t.Fatalf("retry: %d, %v", gen, err)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || d.OwnerGeneration != 2 {
		t.Fatalf("row %+v", d)
	}
}

// The record names this node, but meta.db did not take the row: a retry
// finishes at that generation, without the release point it cannot trust.
func TestAdoptResumesAfterMetaFailure(t *testing.T) {
	f := releaseFixture(t)
	f.releasedByOther("a", 2)
	f.setOwner("a", backup.Owner{Node: testNode, Generation: 2, State: backup.OwnerOwned})
	before := f.owner("a")
	gen, err := f.tier.Adopt(f.ctx, "a", false, nil)
	if err != nil || gen != 2 {
		t.Fatalf("adopt: %d, %v", gen, err)
	}
	if o := f.owner("a"); o != before {
		t.Fatalf("owner rewritten: %+v", o)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || d.OwnerGeneration != 2 || d.Offload != nil {
		t.Fatalf("row %+v", d)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
}

// A database without a record needs force.
func TestAdoptWithoutOwnerRecord(t *testing.T) {
	f := releaseFixture(t)
	f.releasedByOther("a", 1)
	if err := f.store.Delete(f.ctx, backup.OwnerKey("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.tier.Adopt(f.ctx, "a", false, noUsage); !errors.Is(err, ErrNoOwnerRecord) {
		t.Fatalf("without force: %v", err)
	}
	if gen, err := f.tier.Adopt(f.ctx, "a", true, noUsage); err != nil || gen != 1 {
		t.Fatalf("forced: %d, %v", gen, err)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v", o)
	}
}

// Adopting back a database this node released replaces its tombstone and
// lifts the fence only once the row is committed.
func TestAdoptReplacesTombstone(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	if _, err := f.tier.Release(f.ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	if err := f.meta.MarkTombstone(f.ctx, "a", true, false); err != nil {
		t.Fatal(err)
	}
	f.setOwner("a", backup.Owner{Node: "node-b", Generation: 3, State: backup.OwnerReleased})
	gen, err := f.tier.Adopt(f.ctx, "a", false, nil)
	if err != nil || gen != 4 {
		t.Fatalf("adopt: %d, %v", gen, err)
	}
	d := f.row("a")
	if d.State != meta.StateOffloaded || d.OwnedElsewhere || d.OwnerGeneration != 4 || f.backups.Fenced("a") {
		t.Fatalf("row %+v, fenced %v", d, f.backups.Fenced("a"))
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
}

// A release whose "released" write was lost leaves a tombstone while the
// record still names this node. Adopting it back must replace the record at
// the next generation: the lost write, if it lands late, then fails.
func TestAdoptReclaimsInterruptedRelease(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	suffix := "/owner.json"
	f.store.failSuffix.Store(&suffix)
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrReleaseNotRecorded) {
		t.Fatalf("release: %v", err)
	}
	f.store.failSuffix.Store(nil)
	_, oldVersion, err := backup.ReadOwner(f.ctx, f.store, "a")
	if err != nil {
		t.Fatal(err)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned}) {
		t.Fatalf("owner before adopt %+v", o)
	}
	gen, err := f.tier.Adopt(f.ctx, "a", false, nil)
	if err != nil || gen != 2 {
		t.Fatalf("adopt: %d, %v", gen, err)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 2, State: backup.OwnerOwned}) {
		t.Fatalf("owner after adopt %+v", o)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || d.OwnerGeneration != 2 || d.Offload != nil {
		t.Fatalf("row %+v", d)
	}
	// The release's lost write lands now, with the version it read.
	late := backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerReleased}
	if err := backup.UpdateOwner(f.ctx, f.store, "a", late, oldVersion); !errors.Is(err, backup.ErrConflict) {
		t.Fatalf("late release write: %v, want ErrConflict", err)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 2, State: backup.OwnerOwned}) {
		t.Fatalf("owner after the late write %+v", o)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h := f.acquire("a")
	defer h.Release()
	if n := f.count(h); n != 2 {
		t.Fatalf("%d rows", n)
	}
}

// The no-op answer for a database owned here reads outside Exclusive, so it
// never lifts a fence.
func TestAdoptNoOpKeepsFence(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.restartFence("a")
	if gen, err := f.tier.Adopt(f.ctx, "a", false, nil); err != nil || gen != 1 {
		t.Fatalf("adopt: %d, %v", gen, err)
	}
	if !f.backups.Fenced("a") {
		t.Fatal("no-op adopt lifted the fence")
	}
}
