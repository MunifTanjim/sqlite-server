package tier

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// ownerReads counts the reads of ownership records from now on.
func (f *fixture) ownerReads() *atomic.Int32 {
	var n atomic.Int32
	f.ownerReadHook(func(int32) error { n.Add(1); return nil })
	return &n
}

// restartFence fences id as a start of the process does.
func (f *fixture) restartFence(id string) {
	f.t.Helper()
	if err := f.backups.FenceAtStart(f.ctx); err != nil {
		f.t.Fatal(err)
	}
	if !f.backups.Fenced(id) {
		f.t.Fatalf("%s not fenced", id)
	}
}

func (f *fixture) wantTombstone(id string, ownedElsewhere bool) {
	f.t.Helper()
	d := f.row(id)
	if d.State != meta.StateReleased || d.OwnedElsewhere != ownedElsewhere {
		f.t.Fatalf("row %+v, want a tombstone (owned elsewhere %v)", d, ownedElsewhere)
	}
	if f.hasDir(id) {
		f.t.Fatal("tombstone kept its files")
	}
	if !f.backups.Fenced(id) {
		f.t.Fatal("tombstone not fenced")
	}
}

func TestFirstOpenOwnedHereLiftsFence(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	f.restartFence("a")
	reads := f.ownerReads()
	h := f.acquire("a")
	h.Release()
	if f.backups.Fenced("a") {
		t.Fatal("still fenced after the check passed")
	}
	f.closeDB("a")
	h = f.acquire("a")
	h.Release()
	if reads.Load() != 1 {
		t.Fatalf("%d owner reads, want 1 per process", reads.Load())
	}
}

func TestFirstOpenOwnedElsewhere(t *testing.T) {
	for name, o := range map[string]backup.Owner{
		"other node":       {Node: "node-b", Generation: 2, State: backup.OwnerOwned},
		"later generation": {Node: testNode, Generation: 2, State: backup.OwnerOwned},
		"released by b":    {Node: "node-b", Generation: 2, State: backup.OwnerReleased},
	} {
		t.Run(name, func(t *testing.T) {
			f := releaseFixture(t)
			f.owned("a", 2)
			f.setOwner("a", o)
			f.restartFence("a")
			before := f.bucket()
			if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrNotOnNode) {
				t.Fatalf("acquire: %v, want ErrNotOnNode", err)
			}
			f.wantTombstone("a", true)
			if after := f.bucket(); !equalObjects(before, after) {
				t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
			}
			if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrReleased) {
				t.Fatalf("second acquire: %v", err)
			}
		})
	}
}

// A record that says released by this node while the row is local: another
// node may adopt it any time.
func TestFirstOpenOwnerReleasedHere(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.setOwner("a", backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerReleased})
	f.restartFence("a")
	if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("acquire: %v", err)
	}
	f.wantTombstone("a", false)
}

// putManifest stores a manifest of id built from its row.
func (f *fixture) putManifest(id string) {
	f.t.Helper()
	b, err := json.Marshal(backup.ManifestOf(f.row(id), nil, nil))
	if err != nil {
		f.t.Fatal(err)
	}
	if err := f.store.Store.Put(f.ctx, backup.ManifestKey(id), bytes.NewReader(b)); err != nil {
		f.t.Fatal(err)
	}
}

// purgeShaped deletes the ownership record and manifest of id, as the purge
// of another node leaves them.
func (f *fixture) purgeShaped(id string) {
	f.t.Helper()
	for _, k := range []string{backup.OwnerKey(id), backup.ManifestKey(id)} {
		if err := f.store.Store.Delete(f.ctx, k); err != nil && !errors.Is(err, backup.ErrNotExist) {
			f.t.Fatal(err)
		}
	}
}

// wantGoneTombstone checks that id is a tombstone for a gone record that
// kept its local files.
func (f *fixture) wantGoneTombstone(id string) {
	f.t.Helper()
	d := f.row(id)
	if d.State != meta.StateReleased || !d.OwnedElsewhere || !d.OwnerAbsent {
		f.t.Fatalf("row %+v, want a tombstone for a gone record", d)
	}
	if !f.hasDir(id) {
		f.t.Fatal("tombstone for a gone record lost its local files")
	}
	if !f.backups.Fenced(id) {
		f.t.Fatal("tombstone not fenced")
	}
}

// wantUncheckedOpen checks that id opens for reads, fenced, with its row and
// files as they were.
func (f *fixture) wantUncheckedOpen(id string, before meta.Database) {
	f.t.Helper()
	h, err := f.mgr.Acquire(f.ctx, id, openOpts)
	if err != nil {
		f.t.Fatalf("acquire: %v, want an unchecked open", err)
	}
	if n := f.count(h); n != 1 {
		f.t.Fatalf("read %d rows", n)
	}
	h.Release()
	if !f.backups.Fenced(id) {
		f.t.Fatal("not fenced")
	}
	if d := f.row(id); d.State != before.State || d.OwnedElsewhere || d.OwnerAbsent || d.OwnerGeneration != before.OwnerGeneration {
		f.t.Fatalf("row %+v, was %+v", d, before)
	}
	if !f.hasDir(id) {
		f.t.Fatal("local files removed")
	}
}

// A missing record and manifest of a database created with a record: its
// owner purged it. The row becomes a tombstone but keeps its local files.
func TestFirstOpenMissingOwner(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.purgeShaped("a")
	f.restartFence("a")
	if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("acquire: %v", err)
	}
	f.wantGoneTombstone("a")
	if _, _, err := backup.ReadOwner(f.ctx, f.store, "a"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("record recreated: %v", err)
	}
	// A later start keeps the files too.
	if err := f.tier.CleanLeftovers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if !f.hasDir("a") {
		t.Fatal("CleanLeftovers removed the files of a gone record's tombstone")
	}
}

// A missing record while the manifest is still there is not a purge: the
// ownership stays unchecked.
func TestFirstOpenMissingOwnerWithManifest(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.putManifest("a")
	if err := f.store.Store.Delete(f.ctx, backup.OwnerKey("a")); err != nil {
		t.Fatal(err)
	}
	f.restartFence("a")
	f.wantUncheckedOpen("a", f.row("a"))
}

// Without the node marker read in this process, a missing record is never
// taken for a purge.
func TestFirstOpenMissingOwnerWithoutMarker(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.NodeID = testNode })
	f.owned("a", 1)
	f.purgeShaped("a")
	f.restartFence("a")
	f.wantUncheckedOpen("a", f.row("a"))
}

// A database from before ownership records gets one; if another writer
// created it first, the record is read again.
func TestFirstOpenLegacyDatabase(t *testing.T) {
	f := releaseFixture(t)
	f.withRows("a", 1)
	f.withRows("b", 1)
	f.restartFence("a")
	h := f.acquire("a")
	h.Release()
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v", o)
	}
	if d := f.row("a"); d.OwnerGeneration != 1 || f.backups.Fenced("a") {
		t.Fatalf("row %+v, fenced %v", d, f.backups.Fenced("a"))
	}
	// b: another node creates the record between the read and the create.
	hook := func(key string) {
		if key == backup.OwnerKey("b") {
			if err := backup.CreateOwner(f.ctx, f.store.Store, "b", backup.Owner{Node: "node-b", Generation: 1, State: backup.OwnerOwned}); err != nil {
				t.Error(err)
			}
		}
	}
	f.store.putHook.Store(&hook)
	defer f.store.putHook.Store(nil)
	if _, err := f.mgr.Acquire(f.ctx, "b", openOpts); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("acquire b: %v", err)
	}
	f.wantTombstone("b", true)
}

// The record an earlier check created, whose row update did not land.
func TestFirstOpenLegacyRecordAlreadyCreated(t *testing.T) {
	f := releaseFixture(t)
	f.withRows("a", 1)
	f.setOwner("a", backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned})
	f.restartFence("a")
	h := f.acquire("a")
	h.Release()
	if d := f.row("a"); d.OwnerGeneration != 1 || d.State != meta.StateActive || f.backups.Fenced("a") {
		t.Fatalf("row %+v, fenced %v", d, f.backups.Fenced("a"))
	}
}

// With the record unreadable the database opens fenced; checks are retried
// no more often than ownerRecheckInterval, by Ensure in the background, and
// a passing one lifts the fence.
func TestFirstOpenOwnerUnreadable(t *testing.T) {
	t.Cleanup(SetOwnerRecheckInterval(200 * time.Millisecond))
	f := releaseFixture(t)
	f.owned("a", 2)
	f.restartFence("a")
	var failing atomic.Bool
	failing.Store(true)
	var reads atomic.Int32
	f.ownerReadHook(func(int32) error {
		reads.Add(1)
		if failing.Load() {
			return errors.New("bucket unreachable")
		}
		return nil
	})
	h := f.acquire("a")
	if n := f.count(h); n != 2 {
		t.Fatalf("read %d rows", n)
	}
	before := f.bucket()
	f.exec(h, "INSERT INTO t (v) VALUES ('x')")
	h.Release()
	if !f.backups.Fenced("a") {
		t.Fatal("not fenced")
	}
	// Within the interval: no read.
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if reads.Load() != 1 {
		t.Fatalf("%d owner reads within the interval", reads.Load())
	}
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("uploaded while unchecked:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
	failing.Store(false)
	time.Sleep(ownerRecheckInterval)
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for f.backups.Fenced("a") {
		if time.Now().After(deadline) {
			t.Fatal("check never retried")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The replicator retries after its back-off.
	deadline = time.Now().Add(10 * time.Second)
	for equalObjects(before, f.bucket()) {
		if time.Now().After(deadline) {
			t.Fatal("nothing shipped after the check passed")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A database open during an outage whose record turns out to name another
// node is closed and made a tombstone by the timed recheck, with no further
// request.
func TestRecheckClosesDatabaseOwnedElsewhere(t *testing.T) {
	t.Cleanup(SetOwnerRecheckInterval(10 * time.Millisecond))
	f := releaseFixture(t)
	f.owned("a", 2)
	f.restartFence("a")
	var failing atomic.Bool
	failing.Store(true)
	f.ownerReadHook(func(int32) error {
		if failing.Load() {
			return errors.New("bucket unreachable")
		}
		return nil
	})
	h := f.acquire("a")
	h.Release()
	failing.Store(false)
	f.setOwner("a", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	deadline := time.Now().Add(5 * time.Second)
	for f.row("a").State != meta.StateReleased {
		if time.Now().After(deadline) {
			t.Fatal("no recheck made it a tombstone")
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.wantTombstone("a", true)
	if ids := f.mgr.OpenIDs(); len(ids) != 0 {
		t.Fatalf("still open: %v", ids)
	}
}

// An offloaded database is checked before its cold start.
func TestColdStartChecksOwner(t *testing.T) {
	f := releaseFixture(t)
	f.offloaded("a", 2)
	f.setOwner("a", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	f.restartFence("a")
	f.store.gets.Store(0)
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("ensure: %v", err)
	}
	f.wantTombstone("a", true)
	if n := f.store.gets.Load(); n != 1 { // the owner read only
		t.Fatalf("%d gets, want only the owner read", n)
	}

	// Unreadable: the cold start is refused and the row stays offloaded.
	f.offloaded("b", 1)
	f.restartFence("b")
	f.ownerReadHook(func(int32) error { return errors.New("bucket unreachable") })
	if err := f.tier.Ensure(f.ctx, "b"); !errors.Is(err, ErrOwnerUnchecked) {
		t.Fatalf("ensure b: %v", err)
	}
	if d := f.row("b"); d.State != meta.StateOffloaded || f.hasDir("b") {
		t.Fatalf("row %+v", d)
	}
}

// An offload of a database not checked since the start checks it first and
// uploads nothing for one owned elsewhere.
func TestOffloadChecksOwner(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	f.setOwner("a", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	f.restartFence("a")
	before := f.bucket()
	if err := f.tier.Offload(f.ctx, "a"); !errors.Is(err, ErrNotOnNode) {
		t.Fatalf("offload: %v", err)
	}
	f.wantTombstone("a", true)
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
}

// A manifest write of a fenced database checks ownership first.
func TestManifestWriteChecksOwner(t *testing.T) {
	f := releaseFixture(t)
	f.backups.SetOwnerCheck(f.tier.CheckOwner)
	f.owned("a", 1)
	f.owned("b", 1)
	f.setOwner("b", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	f.restartFence("a")
	for _, id := range []string{"a", "b"} {
		if err := f.meta.MarkManifestPending(f.ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	before := f.bucket()
	if err := f.backups.WriteManifestOf(f.ctx, "a"); err != nil {
		t.Fatalf("manifest of a: %v", err)
	}
	if f.backups.Fenced("a") {
		t.Fatal("a still fenced")
	}
	if err := f.backups.WriteManifestOf(f.ctx, "b"); !errors.Is(err, backup.ErrReleased) {
		t.Fatalf("manifest of b: %v", err)
	}
	f.wantTombstone("b", true)
	after := f.bucket()
	for k, v := range after {
		if strings.HasPrefix(k, "dbs/b/") && before[k] != v {
			t.Fatalf("%s written", k)
		}
	}
}

// A release that marks the row released between the check's row read and
// its owner read keeps its fence: the fence is lifted only from a row read
// under the lock the release holds.
func TestUnheldCheckKeepsFenceOfRowReleasedMeanwhile(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.restartFence("a")
	f.ownerReadHook(func(n int32) error {
		if n == 1 {
			// The check has read the row as active. A release confirms
			// ownership (lifting the fence, as releaseClosed does), marks
			// the row released and fences it, before owner.json says so.
			f.backups.Unfence("a")
			if err := f.backups.Release(f.ctx, "a", nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err := f.tier.CheckOwner(f.ctx, "a"); !errors.Is(err, ErrReleased) {
		t.Fatalf("check: %v, want ErrReleased", err)
	}
	if !f.backups.Fenced("a") {
		t.Fatal("released row unfenced")
	}
	if d := f.row("a"); d.State != meta.StateReleased {
		t.Fatalf("row %+v", d)
	}
}

// A purge cut short after it deleted owner.json is resumed: the check takes
// the record's absence as the purge's own doing.
func TestCheckResumesPurge(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	if err := f.meta.DeleteDatabase(f.ctx, "a", f.clock.now()); err != nil {
		t.Fatal(err)
	}
	if err := f.meta.MarkPurging(f.ctx, "a", f.clock.now()); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Delete(f.ctx, backup.OwnerKey("a")); err != nil {
		t.Fatal(err)
	}
	f.restartFence("a")
	if err := f.tier.CheckOwnerHeld(f.ctx, "a"); err != nil {
		t.Fatalf("check: %v", err)
	}
	if f.backups.Fenced("a") {
		t.Fatal("purge cannot resume: still fenced")
	}
	if d := f.row("a"); d.State == meta.StateReleased {
		t.Fatalf("row %+v", d)
	}
	if _, _, err := backup.ReadOwner(f.ctx, f.store, "a"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("record recreated: %v", err)
	}
}

// Once the fence lifts, the replicator ships at once instead of waiting out
// the back-off its fenced syncs built up.
func TestLiftedFenceShipsAtOnce(t *testing.T) {
	t.Cleanup(SetOwnerRecheckInterval(time.Second))
	f := releaseFixture(t)
	f.owned("a", 1)
	f.restartFence("a")
	var failing atomic.Bool
	failing.Store(true)
	f.ownerReadHook(func(int32) error {
		if failing.Load() {
			return errors.New("bucket unreachable")
		}
		return nil
	})
	h := f.acquire("a")
	f.exec(h, "INSERT INTO t (v) VALUES ('x')")
	h.Release()
	// Fenced syncs fail at about 0 s, 1 s and 3 s; the next waits 4 s.
	time.Sleep(3500 * time.Millisecond)
	before := f.bucket()
	failing.Store(false)
	// A background recheck that failed less than the interval ago makes the
	// check wait out the throttle; time the shipping from when it passes.
	deadline := time.Now().Add(3 * time.Second)
	for {
		err := f.tier.CheckOwner(f.ctx, "a")
		if err == nil {
			break
		}
		if !errors.Is(err, ErrOwnerUnchecked) || time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	start := time.Now()
	for equalObjects(before, f.bucket()) {
		if time.Since(start) > 1500*time.Millisecond {
			t.Fatal("not shipped within 1.5 s of the fence lifting")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Until the node marker is verified in this process (its check is pending,
// or found another deployment's marker), a present owner.json naming this
// node confirms nothing: the database stays fenced, nothing is written
// under its prefix, and a legacy database gets no record.
func TestOwnerCheckNeedsVerifiedMarker(t *testing.T) {
	// Registered before the fixture so the restore runs after the fixture's
	// cleanup has stopped the background recheck that reads the interval.
	t.Cleanup(SetOwnerRecheckInterval(10 * time.Millisecond))
	f := newFixture(t, func(o *Options) { o.NodeID = testNode })
	if err := os.MkdirAll(f.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	f.owned("a", 1)
	f.create("legacy")
	f.putNodeMarker()
	f.restartFence("a")
	f.restartFence("legacy")
	var puts atomic.Int32
	hook := func(key string) {
		if strings.HasPrefix(key, "dbs/") {
			puts.Add(1)
		}
	}
	f.store.putHook.Store(&hook)
	t.Cleanup(func() { f.store.putHook.Store(nil) })
	for _, id := range []string{"a", "legacy"} {
		if err := f.tier.CheckOwner(f.ctx, id); !errors.Is(err, ErrOwnerUnchecked) {
			t.Fatalf("%s: check %v, want ErrOwnerUnchecked", id, err)
		}
		if !f.backups.Fenced(id) {
			t.Fatalf("%s: fence lifted without a verified marker", id)
		}
	}
	h := f.acquire("a")
	f.exec(h, "INSERT INTO t (v) VALUES ('x')")
	h.Release()
	f.closeDB("a")
	if n := puts.Load(); n != 0 {
		t.Fatalf("%d writes under dbs/ without a verified marker", n)
	}
	if _, _, err := backup.ReadOwner(f.ctx, f.store, "legacy"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("legacy record created: %v", err)
	}
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnerUnavailable) {
		t.Fatalf("release: %v, want ErrOwnerUnavailable", err)
	}
	if err := f.backups.StartNodeMarker(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.store.putHook.Store(nil)
	deadline := time.Now().Add(5 * time.Second)
	for f.backups.Fenced("a") {
		if time.Now().After(deadline) {
			t.Fatal("fence not lifted once the marker is verified")
		}
		time.Sleep(10 * time.Millisecond)
		_ = f.tier.CheckOwner(f.ctx, "a")
	}
}

// putNodeMarker stores this node's marker in the bucket, as an earlier
// start left it.
func (f *fixture) putNodeMarker() {
	f.t.Helper()
	b, err := json.Marshal(backup.NodeMarker{Node: testNode, Instance: "earlier", StartedAt: time.Now().Add(-48 * time.Hour)})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := f.store.Store.PutIfNotExist(f.ctx, backup.NodeMarkerKey(testNode), bytes.NewReader(b)); err != nil {
		f.t.Fatal(err)
	}
}
