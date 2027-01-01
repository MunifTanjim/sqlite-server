package tier

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// snapshotPuts counts the level-9 puts to the bucket from now on.
func (f *fixture) snapshotPuts() *atomic.Int32 {
	var n atomic.Int32
	hook := func(key string) {
		if strings.Contains(key, "/ltx/9/") {
			n.Add(1)
		}
	}
	f.store.putHook.Store(&hook)
	f.t.Cleanup(func() { f.store.putHook.Store(nil) })
	return &n
}

// blockGets holds every Get until release is called or the Get's context
// ends; entered receives once per held Get.
func (f *fixture) blockGets() (entered <-chan struct{}, release func()) {
	ch := make(chan struct{}, 64)
	gate := make(chan struct{})
	hook := func(ctx context.Context, key string) error {
		ch <- struct{}{}
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.store.getHook.Store(&hook)
	var once sync.Once
	release = func() {
		once.Do(func() {
			f.store.getHook.Store(nil)
			close(gate)
		})
	}
	f.t.Cleanup(release)
	return ch, release
}

// offloaded creates id with n rows and offloads it.
func (f *fixture) offloaded(id string, n int) meta.OffloadPoint {
	f.t.Helper()
	f.withRows(id, n)
	if err := f.tier.Offload(f.ctx, id); err != nil {
		f.t.Fatal(err)
	}
	d := f.row(id)
	if d.State != meta.StateOffloaded || d.Offload == nil || f.hasDir(id) {
		f.t.Fatalf("not offloaded: %+v", d)
	}
	f.store.gets.Store(0)
	return *d.Offload
}

// waitCaughtUp waits until the replicator of id has shipped everything.
func (f *fixture) waitCaughtUp(id string) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !f.backups.CaughtUp(id) {
		if time.Now().After(deadline) {
			f.t.Fatalf("%s did not catch up", id)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *fixture) ensureShort(id string) error {
	ctx, cancel := context.WithTimeout(f.ctx, 20*time.Millisecond)
	defer cancel()
	return f.tier.Ensure(ctx, id)
}

func TestColdStartRestoresAndContinuesChain(t *testing.T) {
	f := newFixture(t, nil)
	p := f.offloaded("a", 20)
	// The offload snapshot is older than the snapshot interval: a resumed
	// chain would take a new snapshot on its first sync unless seeded.
	st, err := f.meta.GetBackupState(f.ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	st.LastSnapshotAt = &old
	if err := f.meta.PutBackupStateUrgent(f.ctx, st); err != nil {
		t.Fatal(err)
	}
	puts := f.snapshotPuts()

	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateActive || d.Offload != nil || !f.hasDir("a") {
		t.Fatalf("after cold start: %+v, dir %v", d, f.hasDir("a"))
	}
	if s := f.tier.Stats(); s.ColdStarts != 1 || s.ColdStartFailures != 0 {
		t.Fatalf("stats %+v", s)
	}
	// A second Ensure has nothing to do.
	gets := f.store.gets.Load()
	if err := f.tier.Ensure(f.ctx, "a"); err != nil || f.store.gets.Load() != gets {
		t.Fatalf("second ensure: %v, gets %d -> %d", err, gets, f.store.gets.Load())
	}

	h := f.acquire("a")
	if n := f.count(h); n != 20 {
		t.Fatalf("rows %d", n)
	}
	f.waitCaughtUp("a")
	if n := puts.Load(); n != 0 {
		t.Fatalf("snapshot puts after cold start: %d", n)
	}
	// New writes continue the chain as level-0 files.
	f.exec(h, "INSERT INTO t (v) VALUES ('after')")
	f.waitCaughtUp("a")
	h.Release()
	f.closeDB("a")
	if n := puts.Load(); n != 0 {
		t.Fatalf("snapshot puts after a write: %d", n)
	}
	key := backup.LTXKey("a", 0, p.TXID+1, p.TXID+1)
	objs, err := f.store.List(f.ctx, key)
	if err != nil || len(objs) != 1 {
		t.Fatalf("level-0 file %s: %v, %v", key, objs, err)
	}
	res, err := backup.RestoreDBWith(f.ctx, f.store, f.eng, t.TempDir(), "a", nil, backup.RestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	local, err := backup.FileChecksum(filepath.Join(f.dir("a"), "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	if res.TXID != p.TXID+1 || res.PostApplyChecksum != local {
		t.Fatalf("restore %+v, want txid %d checksum %d", res, p.TXID+1, local)
	}

	// The next offload records a new point, and the next cold start
	// verifies against it.
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.Offload == nil || d.Offload.TXID != p.TXID+1 || d.Offload.Checksum != local {
		t.Fatalf("second offload point %+v", d.Offload)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h = f.acquire("a")
	if n := f.count(h); n != 21 {
		t.Fatalf("rows after second cold start %d", n)
	}
	h.Release()
}

func TestColdStartSingleFlight(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 5)
	entered, release := f.blockGets()

	// Callers whose wait ends get ErrColdStartPending; the restore goes on.
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- f.ensureShort("a")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, ErrColdStartPending) {
			t.Fatalf("got %v, want ErrColdStartPending", err)
		}
	}
	<-entered
	if f.row("a").State != meta.StateOffloaded {
		t.Fatal("row changed before the restore finished")
	}
	// A request meanwhile never opens an empty database.
	if _, err := f.mgr.Acquire(f.ctx, "a", engine.OpenOptions{ManualCheckpoint: true}); !errors.Is(err, dbmanager.ErrUnavailable) {
		t.Fatalf("acquire during cold start: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- f.tier.Ensure(f.ctx, "a") }()
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := f.store.gets.Load(); n != 1 {
		t.Fatalf("gets = %d, want one restore's", n)
	}
	if s := f.tier.Stats(); s.ColdStarts != 1 {
		t.Fatalf("stats %+v", s)
	}
	h := f.acquire("a")
	if n := f.count(h); n != 5 {
		t.Fatalf("rows %d", n)
	}
	h.Release()
}

func TestColdStartFailureLeavesOffloaded(t *testing.T) {
	f := newFixture(t, nil)
	p := f.offloaded("a", 5)
	errGet := errors.New("get failed")
	hook := func(context.Context, string) error { return errGet }
	f.store.getHook.Store(&hook)
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, errGet) {
		t.Fatalf("got %v, want the store error", err)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || d.Offload == nil || *d.Offload != p || f.hasDir("a") {
		t.Fatalf("after a failed cold start: %+v, dir %v", d, f.hasDir("a"))
	}
	if s := f.tier.Stats(); s.ColdStartFailures != 1 || s.ColdStarts != 0 {
		t.Fatalf("stats %+v", s)
	}
	if _, err := f.mgr.Acquire(f.ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrOffloaded) {
		t.Fatalf("acquire after failure: %v", err)
	}
	// The next Ensure retries.
	f.store.getHook.Store(nil)
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h := f.acquire("a")
	if n := f.count(h); n != 5 {
		t.Fatalf("rows %d", n)
	}
	h.Release()
}

func TestColdStartVerifiesOffloadPoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  func(meta.OffloadPoint) meta.OffloadPoint
	}{
		{"checksum", func(p meta.OffloadPoint) meta.OffloadPoint { p.Checksum++; return p }},
		{"txid", func(p meta.OffloadPoint) meta.OffloadPoint { p.TXID++; return p }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, nil)
			p := f.offloaded("a", 5)
			bad := tc.bad(p)
			if err := f.meta.SetState(f.ctx, "a", meta.StateActive); err != nil {
				t.Fatal(err)
			}
			if err := f.meta.MarkOffloaded(f.ctx, "a", bad); err != nil {
				t.Fatal(err)
			}
			if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, ErrRestoreMismatch) {
				t.Fatalf("got %v, want ErrRestoreMismatch", err)
			}
			if d := f.row("a"); d.State != meta.StateOffloaded || d.Offload == nil || *d.Offload != bad || f.hasDir("a") {
				t.Fatalf("after mismatch: %+v, dir %v", d, f.hasDir("a"))
			}
			if s := f.tier.Stats(); s.ColdStartFailures != 1 {
				t.Fatalf("stats %+v", s)
			}
			if _, err := f.mgr.Acquire(f.ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrOffloaded) {
				t.Fatalf("acquire after mismatch: %v", err)
			}
		})
	}
}

// TestColdStartWithoutOffloadPoint: a row with no offload point, as one
// marked offloaded by recover, is restored without the check.
func TestColdStartWithoutOffloadPoint(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 3)
	f.closeDB("a")
	if err := f.meta.SetState(f.ctx, "a", meta.StateOffloaded); err != nil {
		t.Fatal(err)
	}
	if err := backup.RemoveDir(f.dir("a")); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h := f.acquire("a")
	if n := f.count(h); n != 3 {
		t.Fatalf("rows %d", n)
	}
	h.Release()
}

// TestColdStartExcludesOtherOperations: while a cold start runs, no other
// operation on the id touches its files: delete (through Exclude) and
// offload are refused, and every Exclusive user (purge, undelete, admin
// restore) gets ErrUnavailable.
func TestColdStartExcludesOtherOperations(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 5)
	entered, release := f.blockGets()
	if err := f.ensureShort("a"); !errors.Is(err, ErrColdStartPending) {
		t.Fatalf("got %v", err)
	}
	<-entered
	ran := false
	if err := f.tier.Exclude("a", func() error { ran = true; return nil }); !errors.Is(err, ErrColdStartPending) || ran {
		t.Fatalf("exclude during cold start: %v, ran %v", err, ran)
	}
	if err := f.tier.Offload(f.ctx, "a"); !errors.Is(err, dbmanager.ErrUnavailable) {
		t.Fatalf("offload during cold start: %v", err)
	}
	if err := f.mgr.Exclusive(f.ctx, "a", func() error { return nil }); !errors.Is(err, dbmanager.ErrUnavailable) {
		t.Fatalf("exclusive during cold start: %v", err)
	}
	release()
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Exclude("a", func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("exclude after cold start: %v, ran %v", err, ran)
	}
}

// TestExcludeRefusesColdStart: while Exclude runs fn, a cold start of the id
// is refused.
func TestExcludeRefusesColdStart(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 1)
	var inner error
	if err := f.tier.Exclude("a", func() error {
		inner = f.tier.Ensure(f.ctx, "a")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(inner, ErrBusy) {
		t.Fatalf("ensure inside exclude: %v", inner)
	}
	if f.store.gets.Load() != 0 || f.row("a").State != meta.StateOffloaded {
		t.Fatal("cold start ran inside exclude")
	}
}

// TestColdStartDeletedRow: a deleted row is not restored.
func TestColdStartDeletedRow(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 1)
	if err := f.meta.DeleteDatabase(f.ctx, "a", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
	if f.hasDir("a") {
		t.Fatal("files restored for a deleted row")
	}
}

// TestCloseCancelsColdStart: Close ends an in-flight restore and waits for
// it; the row stays offloaded with no files, and later Ensures fail.
func TestCloseCancelsColdStart(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 5)
	entered, _ := f.blockGets()
	done := make(chan error, 1)
	go func() { done <- f.tier.Ensure(f.ctx, "a") }()
	<-entered
	closed := make(chan struct{})
	go func() { f.tier.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}
	if err := <-done; err == nil {
		t.Fatal("waiter got nil after Close")
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || f.hasDir("a") {
		t.Fatalf("after Close: %+v, dir %v", d, f.hasDir("a"))
	}
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, dbmanager.ErrClosed) {
		t.Fatalf("ensure after Close: %v", err)
	}
}

// TestColdStartMarkFailureRemovesFiles: a failure after the swap removes the files
// and leaves the row offloaded.
func TestColdStartMarkFailureRemovesFiles(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 2)
	beforeMarkRestored = func(id string) {
		// Purging the row makes MarkRestored fail.
		if err := f.meta.DeleteDatabase(f.ctx, id, time.Now()); err != nil {
			t.Error(err)
		}
		if err := f.meta.MarkPurged(f.ctx, id, time.Now()); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { beforeMarkRestored = nil })
	if err := f.tier.Ensure(f.ctx, "a"); err == nil {
		t.Fatal("cold start succeeded")
	}
	if d := f.row("a"); d.State != meta.StateOffloaded || f.hasDir("a") {
		t.Fatalf("after failed mark: %+v, dir %v", d, f.hasDir("a"))
	}
}

func TestEnsureActiveIsNoop(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 1)
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Ensure(f.ctx, "missing"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
	if f.store.gets.Load() != 0 {
		t.Fatal("restore ran for an active row")
	}
}

func TestEnsureWithoutBackups(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.Backups = nil })
	f.create("a")
	if err := f.meta.MarkOffloaded(f.ctx, "a", meta.OffloadPoint{TXID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Ensure(f.ctx, "a"); !errors.Is(err, ErrBackupsDisabled) {
		t.Fatalf("got %v, want ErrBackupsDisabled", err)
	}
	if f.hasDir("a") || f.row("a").State != meta.StateOffloaded {
		t.Fatal("cold start ran without backups")
	}
}

// TestPrepareRefusesDeletedOffloadedAndReleased: a request that read the row
// before an offload and a delete must not open an empty database, and a
// released database is never opened.
func TestPrepareRefusesDeletedOffloadedAndReleased(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 1)
	if err := f.meta.DeleteDatabase(f.ctx, "a", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.mgr.Acquire(f.ctx, "a", engine.OpenOptions{ManualCheckpoint: true}); !errors.Is(err, ErrOffloaded) {
		t.Fatalf("acquire of a deleted offloaded row: %v", err)
	}
	if f.hasDir("a") {
		t.Fatal("acquire created the directory")
	}
	f.create("r")
	if err := f.meta.SetState(f.ctx, "r", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	if _, err := f.mgr.Acquire(f.ctx, "r", engine.OpenOptions{ManualCheckpoint: true}); !errors.Is(err, ErrReleased) {
		t.Fatalf("acquire of a released row: %v", err)
	}
	if f.hasDir("r") {
		t.Fatal("acquire created the directory of a released row")
	}
}

// TestColdStartRefusalIsNotFailure: a cold start refused because another
// operation holds the id counts as a refusal, not a failure.
func TestColdStartRefusalIsNotFailure(t *testing.T) {
	f := newFixture(t, nil)
	f.offloaded("a", 1)
	held := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- f.mgr.Exclusive(f.ctx, "a", func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	err := f.tier.Ensure(f.ctx, "a")
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(err, dbmanager.ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	if s := f.tier.Stats(); s.ColdStartFailures != 0 || s.ColdStartRefusals != 1 || s.ColdStarts != 0 {
		t.Fatalf("stats %+v", s)
	}
	if err := f.tier.Ensure(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
}
