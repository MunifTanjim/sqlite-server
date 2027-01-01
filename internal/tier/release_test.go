package tier

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

var openOpts = engine.OpenOptions{ManualCheckpoint: true}

func readManifestOf(t *testing.T, f *fixture, id string) backup.Manifest {
	t.Helper()
	var m backup.Manifest
	if err := json.Unmarshal([]byte(f.manifestRaw(id)), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

const testNode = "node-a"

func releaseFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t, func(o *Options) { o.NodeID = testNode })
	if err := os.MkdirAll(f.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// As at server start: the marker is created, so an absent ownership
	// record can be confirmed gone.
	if err := f.backups.StartNodeMarker(f.ctx); err != nil {
		t.Fatal(err)
	}
	return f
}

// owned creates id with n rows, owned by this node at generation 1.
func (f *fixture) owned(id string, n int) {
	f.t.Helper()
	if err := f.meta.CreateDatabase(f.ctx, meta.Database{ID: id, CreatedAt: f.clock.now(), OwnerGeneration: 1}); err != nil {
		f.t.Fatal(err)
	}
	f.setOwner(id, backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerOwned})
	h := f.acquire(id)
	f.exec(h, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < n; i++ {
		f.exec(h, "INSERT INTO t (v) VALUES (randomblob(100))")
	}
	h.Release()
	f.closeDB(id)
}

// setOwner stores o as the ownership record of id, created or replaced.
func (f *fixture) setOwner(id string, o backup.Owner) {
	f.t.Helper()
	_, version, err := backup.ReadOwner(f.ctx, f.store, id)
	switch {
	case errors.Is(err, backup.ErrNotExist):
		err = backup.CreateOwner(f.ctx, f.store, id, o)
	case err == nil:
		err = backup.UpdateOwner(f.ctx, f.store, id, o, version)
	}
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) owner(id string) backup.Owner {
	f.t.Helper()
	o, _, err := backup.ReadOwner(f.ctx, f.store, id)
	if err != nil {
		f.t.Fatal(err)
	}
	return o
}

func (f *fixture) manifestRaw(id string) string {
	f.t.Helper()
	rc, err := f.store.Get(f.ctx, backup.ManifestKey(id))
	if err != nil {
		f.t.Fatal(err)
	}
	defer rc.Close()
	var b strings.Builder
	if _, err := io.Copy(&b, rc); err != nil {
		f.t.Fatal(err)
	}
	return b.String()
}

// flushCounter returns a flush func that counts its calls.
func flushCounter() (func(context.Context) error, *atomic.Int32) {
	var n atomic.Int32
	return func(context.Context) error { n.Add(1); return nil }, &n
}

func TestReleaseActive(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 5)
	flush, flushes := flushCounter()
	txid, err := f.tier.Release(f.ctx, "a", flush)
	if err != nil {
		t.Fatal(err)
	}
	if txid == 0 || flushes.Load() != 1 {
		t.Fatalf("txid %d, flushes %d", txid, flushes.Load())
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerReleased}) {
		t.Fatalf("owner %+v", o)
	}
	if f.hasDir("a") {
		t.Fatal("local files remain")
	}
	d := f.row("a")
	if d.State != meta.StateReleased || d.Offload == nil || d.Offload.TXID != txid {
		t.Fatalf("row %+v", d)
	}
	// The release point is the state the bucket holds.
	res, n := f.restoredRows("a")
	if n != 5 || res.TXID != txid || res.PostApplyChecksum != d.Offload.Checksum {
		t.Fatalf("restored %d rows at %d/%d, released at %+v", n, res.TXID, res.PostApplyChecksum, d.Offload)
	}
	m := readManifestOf(t, f, "a")
	if m.OffloadTXID != txid || m.OffloadChecksum == nil || *m.OffloadChecksum != d.Offload.Checksum {
		t.Fatalf("manifest point %d %v, want %+v", m.OffloadTXID, m.OffloadChecksum, d.Offload)
	}
	// Idempotent: the stored TXID, nothing written.
	before := f.manifestRaw("a")
	again, err := f.tier.Release(f.ctx, "a", flush)
	if err != nil || again != txid {
		t.Fatalf("second release %d, %v; want %d", again, err, txid)
	}
	if f.manifestRaw("a") != before {
		t.Fatal("second release rewrote the manifest")
	}
	// A released database never opens.
	if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrReleased) {
		t.Fatalf("acquire after release: %v", err)
	}
}

func TestReleaseOffloadedSkipsSnapshot(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 3)
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	p := *f.row("a").Offload
	puts := f.snapshotPuts()
	txid, err := f.tier.Release(f.ctx, "a", nil)
	if err != nil || txid != p.TXID {
		t.Fatalf("release %d, %v; want %d", txid, err, p.TXID)
	}
	if puts.Load() != 0 {
		t.Fatalf("snapshot puts %d", puts.Load())
	}
	if f.hasDir("a") {
		t.Fatal("an offloaded release created local files")
	}
	if d := f.row("a"); d.State != meta.StateReleased || d.Offload == nil || *d.Offload != p {
		t.Fatalf("row %+v, want point %+v", d, p)
	}
	if m := readManifestOf(t, f, "a"); m.OffloadTXID != p.TXID || *m.OffloadChecksum != p.Checksum {
		t.Fatalf("manifest %+v", m)
	}
	if f.owner("a").State != backup.OwnerReleased {
		t.Fatalf("owner %+v", f.owner("a"))
	}
}

func TestReleaseOwnedElsewhere(t *testing.T) {
	for name, o := range map[string]backup.Owner{
		"other node":        {Node: "node-b", Generation: 2, State: backup.OwnerOwned},
		"higher generation": {Node: testNode, Generation: 2, State: backup.OwnerOwned},
	} {
		t.Run(name, func(t *testing.T) {
			f := releaseFixture(t)
			f.owned("a", 1)
			if err := f.backups.WriteManifestOf(f.ctx, "a"); err != nil {
				t.Fatal(err)
			}
			before := f.manifestRaw("a")
			f.setOwner("a", o)
			puts := f.snapshotPuts()
			if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
				t.Fatalf("got %v, want ErrOwnedElsewhere", err)
			}
			if f.owner("a") != o || f.manifestRaw("a") != before || puts.Load() != 0 {
				t.Fatalf("bucket written: owner %+v, snapshot puts %d", f.owner("a"), puts.Load())
			}
			if d := f.row("a"); d.State != meta.StateReleased {
				t.Fatalf("row %+v, want a released tombstone", d)
			}
			if f.hasDir("a") {
				t.Fatal("tombstone keeps local files")
			}
		})
	}
}

// A database created before ownership records has none: release creates it.
func TestReleaseCreatesMissingOwner(t *testing.T) {
	f := releaseFixture(t)
	f.withRows("a", 1)
	if _, err := f.tier.Release(f.ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	if o := f.owner("a"); o != (backup.Owner{Node: testNode, Generation: 0, State: backup.OwnerReleased}) {
		t.Fatalf("owner %+v", o)
	}
}

func TestReleaseSnapshotFailureChangesNothing(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	f.store.fail.Store(true)
	_, err := f.tier.Release(f.ctx, "a", nil)
	f.store.fail.Store(false)
	if !errors.Is(err, ErrBackupFailed) {
		t.Fatalf("got %v, want ErrBackupFailed", err)
	}
	f.wantUnchanged("a", 2)
}

func TestReleaseFlushFailureChangesNothing(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	_, err := f.tier.Release(f.ctx, "a", func(context.Context) error { return errors.New("flush failed") })
	if !errors.Is(err, ErrBackupFailed) {
		t.Fatalf("got %v, want ErrBackupFailed", err)
	}
	f.wantUnchanged("a", 2)
}

// wantUnchanged checks that id is still active, owned by this node and has
// its n rows locally.
func (f *fixture) wantUnchanged(id string, n int64) {
	f.t.Helper()
	if d := f.row(id); d.State != meta.StateActive {
		f.t.Fatalf("row %+v", d)
	}
	if o := f.owner(id); o.State != backup.OwnerOwned || o.Node != testNode {
		f.t.Fatalf("owner %+v", o)
	}
	h := f.acquire(id)
	defer h.Release()
	if got := f.count(h); got != n {
		f.t.Fatalf("rows = %d, want %d", got, n)
	}
}

// When every ownership write fails while the record still says owned by
// this node, the row stays released and fenced, never local again: a write
// that timed out can land later. A retry finishes the release.
func TestReleaseOwnerWriteFailureStaysReleased(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	suffix := "/owner.json"
	f.store.failSuffix.Store(&suffix)
	var reads atomic.Int32
	hook := func(_ context.Context, key string) error {
		if strings.HasSuffix(key, suffix) {
			reads.Add(1)
		}
		return nil
	}
	f.store.getHook.Store(&hook)
	_, err := f.tier.Release(f.ctx, "a", nil)
	f.store.failSuffix.Store(nil)
	f.store.getHook.Store(nil)
	if !errors.Is(err, ErrReleaseNotRecorded) {
		t.Fatalf("got %v, want ErrReleaseNotRecorded", err)
	}
	// The early read, the read under Exclusive and one before each write.
	if got := reads.Load(); got != 2+ownerAttempts {
		t.Fatalf("owner reads %d, want %d", got, 2+ownerAttempts)
	}
	d := f.row("a")
	if d.State != meta.StateReleased || d.Offload == nil {
		t.Fatalf("row %+v, want released", d)
	}
	if o := f.owner("a"); o.State != backup.OwnerOwned {
		t.Fatalf("owner %+v", o)
	}
	if _, err := f.mgr.Acquire(f.ctx, "a", openOpts); !errors.Is(err, ErrReleased) {
		t.Fatalf("acquire after failed release: %v", err)
	}
	txid, err := f.tier.Release(f.ctx, "a", nil)
	if err != nil || txid != d.Offload.TXID {
		t.Fatalf("retry %d, %v; want %d", txid, err, d.Offload.TXID)
	}
	if f.owner("a").State != backup.OwnerReleased || f.hasDir("a") {
		t.Fatalf("not finished: owner %+v, files %v", f.owner("a"), f.hasDir("a"))
	}
}

// A retry that finds the record foreign makes the row an owned-elsewhere
// tombstone.
func TestReleaseRetryFindsOwnerElsewhere(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	if err := f.backups.Release(f.ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	f.setOwner("a", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("got %v, want ErrOwnedElsewhere", err)
	}
	if d := f.row("a"); !d.OwnedElsewhere || f.hasDir("a") {
		t.Fatalf("row %+v, files %v", d, f.hasDir("a"))
	}
	if o := f.owner("a"); o.Node != "node-b" {
		t.Fatalf("owner %+v", o)
	}
}

// When the outcome of the ownership write is unknown, the row stays
// released, so this node never writes after the record may say released; a
// retry finishes the release.
func TestReleaseOwnerOutcomeUnknownStaysReleased(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	suffix := "/owner.json"
	f.store.failSuffix.Store(&suffix)
	var reads atomic.Int32
	hook := func(_ context.Context, key string) error {
		// The early read and the read under Exclusive succeed.
		if strings.HasSuffix(key, suffix) && reads.Add(1) > 2 {
			return errors.New("read failed")
		}
		return nil
	}
	f.store.getHook.Store(&hook)
	_, err := f.tier.Release(f.ctx, "a", nil)
	f.store.failSuffix.Store(nil)
	f.store.getHook.Store(nil)
	if !errors.Is(err, ErrReleaseNotRecorded) {
		t.Fatalf("got %v, want ErrReleaseNotRecorded", err)
	}
	d := f.row("a")
	if d.State != meta.StateReleased {
		t.Fatalf("row %+v, want released", d)
	}
	txid, err := f.tier.Release(f.ctx, "a", nil)
	if err != nil || txid != d.Offload.TXID {
		t.Fatalf("retry %d, %v; want %d", txid, err, d.Offload.TXID)
	}
	if f.owner("a").State != backup.OwnerReleased || f.hasDir("a") {
		t.Fatalf("not finished: owner %+v, files %v", f.owner("a"), f.hasDir("a"))
	}
}

// A crash after the row was marked released and before the ownership record
// was written: the next release finishes it.
func TestReleaseResumesAfterCrash(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 2)
	p := &meta.OffloadPoint{TXID: 77, Checksum: 5}
	if err := f.backups.Release(f.ctx, "a", p); err != nil {
		t.Fatal(err)
	}
	txid, err := f.tier.Release(f.ctx, "a", nil)
	if err != nil || txid != 77 {
		t.Fatalf("release %d, %v; want 77", txid, err)
	}
	if o := f.owner("a"); o.State != backup.OwnerReleased || o.Node != testNode || o.Generation != 1 {
		t.Fatalf("owner %+v", o)
	}
	if f.hasDir("a") {
		t.Fatal("local files remain")
	}
}

func TestReleaseBusy(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	entered, done := make(chan struct{}), make(chan struct{})
	go f.mgr.Exclusive(f.ctx, "a", func() error { close(entered); <-done; return nil })
	<-entered
	_, err := f.tier.Release(f.ctx, "a", nil)
	close(done)
	if !errors.Is(err, dbmanager.ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
}

func TestReleaseRefusals(t *testing.T) {
	f := releaseFixture(t)
	if _, err := f.tier.Release(f.ctx, "nope", nil); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unknown: %v", err)
	}
	f.owned("del", 1)
	if err := f.meta.DeleteDatabase(f.ctx, "del", f.clock.now()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.tier.Release(f.ctx, "del", nil); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("deleted: %v", err)
	}
	nb := newFixture(t, func(o *Options) { o.Backups = nil; o.NodeID = testNode })
	if _, err := nb.tier.Release(nb.ctx, "a", nil); !errors.Is(err, ErrBackupsDisabled) {
		t.Fatalf("without backups: %v", err)
	}
}

func TestCleanLeftoversRemovesReleasedFiles(t *testing.T) {
	f := releaseFixture(t)
	f.withRows("rel", 1)
	f.withRows("act", 1)
	// A crash after the row was marked released, before its files went.
	if err := f.backups.Release(f.ctx, "rel", nil); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.CleanLeftovers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if f.hasDir("rel") {
		t.Fatal("files of the released row remain")
	}
	if _, err := os.Stat(filepath.Join(f.dir("act"), "data.db")); err != nil {
		t.Fatalf("active database file removed: %v", err)
	}
}

// landingStore stores every owner.json put and then reports it failed, as a
// timeout after the server committed would.
type landingStore struct{ *failingStore }

func (s landingStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	if strings.HasSuffix(key, "/owner.json") {
		if err := s.failingStore.PutIfVersion(ctx, key, r, version); err != nil {
			return err
		}
		return errors.New("timeout after commit")
	}
	return s.failingStore.PutIfVersion(ctx, key, r, version)
}

// An owner write that landed but reported an error is found by the re-read:
// the release completes and the row is never reverted.
func TestReleaseOwnerWriteLandedWithError(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.NodeID = testNode })
	f.owned("a", 2)
	// The tierer writes owner records through the backup service's Store.
	svc := backup.NewService(backup.Options{Store: landingStore{f.store}, Meta: f.meta, Engine: f.eng, DataDir: f.dataDir, NodeID: testNode})
	t.Cleanup(func() { svc.Close() })
	f.putNodeMarker()
	if err := svc.StartNodeMarker(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.tier.o.Backups = svc
	txid, err := f.tier.Release(f.ctx, "a", nil)
	if err != nil || txid == 0 {
		t.Fatalf("release %d, %v", txid, err)
	}
	if d := f.row("a"); d.State != meta.StateReleased {
		t.Fatalf("row %+v, want released", d)
	}
	if f.owner("a").State != backup.OwnerReleased || f.hasDir("a") {
		t.Fatalf("owner %+v, files %v", f.owner("a"), f.hasDir("a"))
	}
}

// owner.json already says released by this node while the row is local: the
// row becomes a tombstone without a snapshot or manifest.
func TestReleaseOwnerAlreadyReleased(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	if err := f.backups.WriteManifestOf(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	f.setOwner("a", backup.Owner{Node: testNode, Generation: 1, State: backup.OwnerReleased})
	before := f.bucket()
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnerReleased) {
		t.Fatalf("got %v, want ErrOwnerReleased", err)
	}
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
	if d := f.row("a"); d.State != meta.StateReleased || d.OwnedElsewhere || f.hasDir("a") {
		t.Fatalf("row %+v, files %v", d, f.hasDir("a"))
	}
	if txid, err := f.tier.Release(f.ctx, "a", nil); err != nil || txid != 0 {
		t.Fatalf("second release %d, %v", txid, err)
	}
}

// bucket returns every object in the bucket by key.
func (f *fixture) bucket() map[string]string {
	f.t.Helper()
	objs, err := f.store.Store.List(f.ctx, "")
	if err != nil {
		f.t.Fatal(err)
	}
	out := map[string]string{}
	for _, o := range objs {
		if strings.HasSuffix(o.Key, ".lock") {
			continue
		}
		rc, err := f.store.Store.Get(f.ctx, o.Key)
		if err != nil {
			f.t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			f.t.Fatal(err)
		}
		out[o.Key] = string(b)
	}
	return out
}

func equalObjects(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

func keysOf(m map[string]string) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

// With owner.json naming another node, nothing this node runs writes to the
// prefix: not the final sync of the open database, not the close-time
// maintenance its close queues, not a snapshot or manifest.
func TestReleaseOwnedElsewhereLeavesBucketUnchanged(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 3)
	// Open with writes shipped, so the close below runs a final sync and
	// queues maintenance.
	h := f.acquire("a")
	f.exec(h, "INSERT INTO t (v) VALUES (randomblob(100))")
	h.Release()
	f.waitCaughtUp("a")
	f.setOwner("a", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	before := f.bucket()
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("got %v, want ErrOwnedElsewhere", err)
	}
	time.Sleep(200 * time.Millisecond) // time for a queued maintenance pass
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
	d := f.row("a")
	if d.State != meta.StateReleased || !d.OwnedElsewhere {
		t.Fatalf("row %+v", d)
	}
	// The tombstone never creates or changes owner.json, even when the new
	// owner has purged the id.
	if err := f.store.Store.Delete(f.ctx, backup.OwnerKey("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("release of tombstone: %v", err)
	}
	if _, _, err := backup.ReadOwner(f.ctx, f.store, "a"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("owner record recreated: %v", err)
	}
}

// A database created with an ownership record whose record and manifest
// are gone was purged by the node that owned it: release must not create a
// record, and keeps the local files.
func TestReleaseMissingOwnerOfOwnedDatabase(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.purgeShaped("a")
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("got %v, want ErrOwnedElsewhere", err)
	}
	if _, _, err := backup.ReadOwner(f.ctx, f.store, "a"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("owner record created: %v", err)
	}
	f.wantGoneTombstone("a")
	// Later releases answer the same and keep the files.
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("second release: %v", err)
	}
	f.wantGoneTombstone("a")
}

// A missing record with the manifest still there: release changes nothing.
func TestReleaseMissingOwnerWithManifest(t *testing.T) {
	f := releaseFixture(t)
	f.owned("a", 1)
	f.putManifest("a")
	if err := f.store.Store.Delete(f.ctx, backup.OwnerKey("a")); err != nil {
		t.Fatal(err)
	}
	before := f.row("a")
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnerUnavailable) {
		t.Fatalf("got %v, want ErrOwnerUnavailable", err)
	}
	if d := f.row("a"); d.State != before.State || d.OwnedElsewhere || d.OwnerAbsent {
		t.Fatalf("row %+v", d)
	}
	if !f.hasDir("a") {
		t.Fatal("local files removed")
	}
}

// foreignOpen prepares id open with shipped writes and owner.json naming
// another node, and returns the bucket as it is then.
func (f *fixture) foreignOpen(id string) map[string]string {
	f.t.Helper()
	f.owned(id, 2)
	h := f.acquire(id)
	f.exec(h, "INSERT INTO t (v) VALUES (randomblob(100))")
	h.Release()
	f.waitCaughtUp(id)
	f.setOwner(id, backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned})
	return f.bucket()
}

// ownerReadHook calls fn with the 1-based number of every owner.json read;
// an error from fn fails the read.
func (f *fixture) ownerReadHook(fn func(n int32) error) {
	var n atomic.Int32
	hook := func(_ context.Context, key string) error {
		if strings.HasSuffix(key, "/owner.json") {
			return fn(n.Add(1))
		}
		return nil
	}
	f.store.getHook.Store(&hook)
	f.t.Cleanup(func() { f.store.getHook.Store(nil) })
}

// A second release of the same id, refused because the first holds it, must
// not lift the fence the first set from a foreign owner.json.
func TestConcurrentReleaseKeepsFence(t *testing.T) {
	f := releaseFixture(t)
	before := f.foreignOpen("a")
	entered, proceed := make(chan struct{}), make(chan struct{})
	f.ownerReadHook(func(n int32) error {
		if n == 2 { // the first call's read under Exclusive
			close(entered)
			<-proceed
		}
		return nil
	})
	first := make(chan error, 1)
	go func() {
		_, err := f.tier.Release(f.ctx, "a", nil)
		first <- err
	}()
	<-entered
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, dbmanager.ErrUnavailable) {
		t.Fatalf("second release: %v, want ErrUnavailable", err)
	}
	if !f.backups.Fenced("a") {
		t.Fatal("second release lifted the fence")
	}
	close(proceed)
	if err := <-first; !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("first release: %v, want ErrOwnedElsewhere", err)
	}
	time.Sleep(200 * time.Millisecond) // time for a queued maintenance pass
	if !f.backups.Fenced("a") {
		t.Fatal("tombstone not fenced")
	}
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
}

// The first read found another node; the read under Exclusive fails. The
// fence stays, so the maintenance the close queued writes nothing.
func TestReleaseSecondOwnerReadFailureKeepsFence(t *testing.T) {
	f := releaseFixture(t)
	before := f.foreignOpen("a")
	f.ownerReadHook(func(n int32) error {
		if n == 2 {
			return errors.New("read failed")
		}
		return nil
	})
	if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnerUnavailable) {
		t.Fatalf("got %v, want ErrOwnerUnavailable", err)
	}
	if !f.backups.Fenced("a") {
		t.Fatal("fence lifted after the failed read")
	}
	time.Sleep(200 * time.Millisecond)
	if after := f.bucket(); !equalObjects(before, after) {
		t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(before))
	}
}
