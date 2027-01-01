package tier

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// goneTombstone makes id, with n rows, a tombstone for a gone record, as a
// start against a bucket without its owner.json and manifest leaves it.
func (f *fixture) goneTombstone(id string, n int) {
	f.t.Helper()
	f.owned(id, n)
	f.purgeShaped(id)
	f.restartFence(id)
	if _, err := f.mgr.Acquire(f.ctx, id, openOpts); !errors.Is(err, ErrNotOnNode) {
		f.t.Fatalf("acquire: %v, want ErrNotOnNode", err)
	}
	f.wantGoneTombstone(id)
}

// A tombstone for a gone record whose owner.json names this node again at
// the row's generation, as after a start against the right bucket, is put
// back: active, with its files, and writable once the ownership check lifts
// the fence.
func TestAbsentTombstoneHealsWhenRecordNamesNode(t *testing.T) {
	f := releaseFixture(t)
	f.goneTombstone("a", 3)
	f.setOwner("a", backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned})
	f.restartFence("a")
	var fencedWrites atomic.Int32
	hook := func(key string) {
		if strings.HasPrefix(key, "dbs/a/") && f.backups.Fenced("a") {
			fencedWrites.Add(1)
		}
	}
	f.store.putHook.Store(&hook)
	t.Cleanup(func() { f.store.putHook.Store(nil) })
	type seen struct {
		state  string
		fenced bool
	}
	var mu sync.Mutex
	var reads []seen
	f.ownerReadHook(func(int32) error {
		d := f.row("a")
		mu.Lock()
		reads = append(reads, seen{d.State, f.backups.Fenced("a")})
		mu.Unlock()
		return nil
	})
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateActive || d.OwnedElsewhere || d.OwnerAbsent || d.OwnerGeneration != 1 {
		t.Fatalf("row %+v, want active and owned", d)
	}
	if f.backups.Fenced("a") {
		t.Fatal("still fenced after the ownership check")
	}
	// The fence is lifted by a read made after the row was put back.
	mu.Lock()
	last := reads[len(reads)-1]
	mu.Unlock()
	if last != (seen{meta.StateActive, true}) {
		t.Fatalf("owner reads %+v: the last must see the row active and fenced", reads)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v", o)
	}
	h := f.acquire("a")
	if n := f.count(h); n != 3 {
		t.Fatalf("read %d rows, want 3", n)
	}
	f.exec(h, "INSERT INTO t (v) VALUES ('after')")
	h.Release()
	f.waitCaughtUp("a")
	if n := fencedWrites.Load(); n != 0 {
		t.Fatalf("%d writes under dbs/a/ while fenced", n)
	}
}

// A tombstone for a gone record whose owner.json is still absent stays, with
// its files, and nothing is written to the bucket.
func TestAbsentTombstoneStaysWithoutRecord(t *testing.T) {
	f := releaseFixture(t)
	f.goneTombstone("a", 1)
	before := f.bucket()
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.wantGoneTombstone("a")
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
}

// A record that names another node, says released, or names this node at
// another generation leaves the tombstone as it is.
func TestAbsentTombstoneStaysForOtherRecord(t *testing.T) {
	for name, o := range map[string]backup.Owner{
		"other node":       {Node: "node-b", Generation: 1, State: backup.OwnerOwned},
		"released":         {Node: testNode, Generation: 1, State: backup.OwnerReleased},
		"later generation": {Node: testNode, Generation: 2, State: backup.OwnerOwned},
	} {
		t.Run(name, func(t *testing.T) {
			f := releaseFixture(t)
			f.goneTombstone("a", 1)
			f.setOwner("a", o)
			if err := f.tier.HealTombstones(f.ctx); err != nil {
				t.Fatal(err)
			}
			f.wantGoneTombstone("a")
		})
	}
}

// A record that cannot be read leaves the tombstone and returns an error; a
// later pass heals it.
func TestAbsentTombstoneHealRetried(t *testing.T) {
	f := releaseFixture(t)
	f.goneTombstone("a", 1)
	f.setOwner("a", backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned})
	var fail atomic.Bool
	fail.Store(true)
	errRead := errors.New("injected read failure")
	f.ownerReadHook(func(int32) error {
		if fail.Load() {
			return errRead
		}
		return nil
	})
	if err := f.tier.HealTombstones(f.ctx); !errors.Is(err, errRead) {
		t.Fatalf("heal: %v, want the read error", err)
	}
	fail.Store(false)
	f.wantGoneTombstone("a")
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateActive || d.OwnerAbsent {
		t.Fatalf("row %+v", d)
	}
}

// An offloaded database has no local files: its tombstone is put back
// offloaded at the offload point of the bucket's manifest, and the first
// request restores it.
func TestAbsentTombstoneHealsOffloaded(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	point := f.row("a").Offload
	owner := f.owner("a")
	m := f.manifestRaw("a")
	f.purgeShaped("a")
	f.restartFence("a")
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("ensure: %v, want ErrNotOnNode", err)
	}
	if d := f.row("a"); d.State != meta.StateReleased || !d.OwnerAbsent {
		t.Fatalf("row %+v", d)
	}
	f.setOwner("a", owner)
	if err := f.store.Store.Put(f.ctx, backup.ManifestKey("a"), strings.NewReader(m)); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateOffloaded || d.OwnerAbsent || d.OwnedElsewhere || d.Offload == nil || *d.Offload != *point {
		t.Fatalf("row %+v (point %+v), want offloaded at the manifest's point %+v", d, d.Offload, point)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h := f.acquire("a")
	if n := f.count(h); n != 2 {
		t.Fatalf("read %d rows, want 2", n)
	}
	h.Release()
}

// A manifest without an offload point: the tombstone is put back offloaded
// without one.
func TestAbsentTombstoneHealsOffloadedWithoutPoint(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	owner := f.owner("a")
	row := f.row("a")
	row.Offload = nil
	f.purgeShaped("a")
	f.restartFence("a")
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("ensure: %v, want ErrNotOnNode", err)
	}
	f.setOwner("a", owner)
	b, err := json.Marshal(backup.ManifestOf(row, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.store.Store.Put(f.ctx, backup.ManifestKey("a"), bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || d.OwnerAbsent || d.Offload != nil {
		t.Fatalf("row %+v, want offloaded without a point", d)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
}

// A release that marked the row released, then could not write owner.json,
// then found the record gone (the wrong bucket, or objects lost for a
// while): once the record is back, the row heals to released, never to
// active, and a retried release finishes the release.
func TestAbsentTombstoneOfReleaseHealsToReleased(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	suffix := "/owner.json"
	f.store.failSuffix.Store(&suffix)
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrReleaseNotRecorded) {
		t.Fatalf("release: %v, want ErrReleaseNotRecorded", err)
	}
	released := f.row("a")
	if released.State != meta.StateReleased || released.Offload == nil {
		t.Fatalf("row %+v", released)
	}
	owner := f.owner("a")
	m := f.manifestRaw("a")
	f.purgeShaped("a")
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("retried release: %v, want ErrOwnedElsewhere", err)
	}
	if d := f.row("a"); !d.OwnerAbsent || !d.TombstoneOfRelease {
		t.Fatalf("row %+v, want a tombstone of a release for a gone record", d)
	}
	f.store.failSuffix.Store(nil)
	f.setOwner("a", owner)
	if err := f.store.Store.Put(f.ctx, backup.ManifestKey("a"), strings.NewReader(m)); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateReleased || d.OwnedElsewhere || d.OwnerAbsent || d.Offload == nil || *d.Offload != *released.Offload {
		t.Fatalf("row %+v (point %+v), want released at %+v", d, d.Offload, released.Offload)
	}
	if !f.backups.Fenced("a") {
		t.Fatal("released row not fenced")
	}
	if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrReleased) {
		t.Fatalf("acquire: %v, want ErrReleased", err)
	}
	txid, err := f.tier.Release(f.ctx, "a", nil)
	if err != nil || txid != released.Offload.TXID {
		t.Fatalf("release: %d, %v, want %d", txid, err, released.Offload.TXID)
	}
	if o := f.owner("a"); o.State != backup.OwnerReleased {
		t.Fatalf("owner %+v", o)
	}
	if f.hasDir("a") {
		t.Fatal("finished release kept the local files")
	}
}

// Healing waits for the node marker to be verified in this process.
func TestAbsentTombstoneHealWaitsForMarker(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.NodeID = testNode })
	if err := os.MkdirAll(f.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	f.owned("a", 1)
	if err := f.meta.MarkTombstone(f.ctx, "a", true, true); err != nil {
		t.Fatal(err)
	}
	f.backups.Fence("a")
	if err := f.tier.HealTombstones(f.ctx); !errors.Is(err, errMarkerUnverified) {
		t.Fatalf("heal: %v, want errMarkerUnverified", err)
	}
	if d := f.row("a"); d.State != meta.StateReleased || !d.OwnerAbsent {
		t.Fatalf("row %+v, healed without a verified marker", d)
	}
	f.putNodeMarker()
	if err := f.backups.StartNodeMarker(f.ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateActive || f.backups.Fenced("a") {
		t.Fatalf("row %+v, fenced %v", d, f.backups.Fenced("a"))
	}
}

// The background healing stops once the node marker check has stopped for
// good (another deployment's marker).
func TestHealingStopsWhenMarkerRefused(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.NodeID = testNode })
	if err := os.MkdirAll(f.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.dataDir, "node-bucket"), []byte("ours\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(backup.NodeMarker{Node: testNode, Bucket: "theirs"})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.store.Store.Put(f.ctx, backup.NodeMarkerKey(testNode), bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	if err := f.backups.StartNodeMarker(f.ctx); !errors.Is(err, backup.ErrWrongBucket) {
		t.Fatalf("marker: %v", err)
	}
	f.tier.StartHealing()
	select {
	case <-f.tier.healDone:
	case <-time.After(5 * time.Second):
		t.Fatal("healing still runs after the marker was refused")
	}
}

// A manifest that cannot be read (not a reliable not-found) leaves the
// tombstone for a later pass instead of restoring it without its point.
func TestAbsentTombstoneHealRetriesManifestReadFailure(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	point := f.row("a").Offload
	owner := f.owner("a")
	m := f.manifestRaw("a")
	f.purgeShaped("a")
	f.restartFence("a")
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("ensure: %v, want ErrNotOnNode", err)
	}
	f.setOwner("a", owner)
	if err := f.store.Store.Put(f.ctx, backup.ManifestKey("a"), strings.NewReader(m)); err != nil {
		t.Fatal(err)
	}
	var fail atomic.Bool
	fail.Store(true)
	errRead := errors.New("injected manifest read failure")
	hook := func(_ context.Context, key string) error {
		if fail.Load() && strings.HasSuffix(key, "/manifest.json") {
			return errRead
		}
		return nil
	}
	f.store.getHook.Store(&hook)
	t.Cleanup(func() { f.store.getHook.Store(nil) })
	if err := f.tier.HealTombstones(f.ctx); !errors.Is(err, errRead) {
		t.Fatalf("heal: %v, want the manifest read error", err)
	}
	if d := f.row("a"); d.State != meta.StateReleased || !d.OwnerAbsent {
		t.Fatalf("row %+v, want the tombstone kept", d)
	}
	fail.Store(false)
	if err := f.tier.HealTombstones(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || d.Offload == nil || *d.Offload != *point {
		t.Fatalf("row %+v (point %+v), want offloaded at %+v", d, d.Offload, point)
	}
}
