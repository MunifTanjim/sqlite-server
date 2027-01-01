package tier

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// failingStore fails every Put and PutIfNotExist while fail is set.
type failingStore struct {
	backup.Store
	fail    atomic.Bool
	gets    atomic.Int32
	getHook atomic.Pointer[func(ctx context.Context, key string) error]
	// putHook, when set, is called with the key of every Put and
	// PutIfNotExist.
	putHook atomic.Pointer[func(key string)]
	// failSuffix, when set, fails every put of a key ending in it.
	failSuffix atomic.Pointer[string]
	// readsFrom, when set, serves every read and list instead.
	readsFrom atomic.Pointer[backup.Store]
}

// reads returns the store reads go to.
func (s *failingStore) reads() backup.Store {
	if p := s.readsFrom.Load(); p != nil {
		return *p
	}
	return s.Store
}

func (s *failingStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	return s.reads().GetRange(ctx, key, off, n)
}

func (s *failingStore) List(ctx context.Context, prefix string) ([]backup.ObjectInfo, error) {
	return s.reads().List(ctx, prefix)
}

func (s *failingStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	return s.reads().ListDirs(ctx, prefix)
}

// failing reports whether a put of key fails.
func (s *failingStore) failing(key string) bool {
	if p := s.failSuffix.Load(); p != nil && strings.HasSuffix(key, *p) {
		return true
	}
	return s.fail.Load()
}

var errPut = errors.New("put failed")

func (s *failingStore) Put(ctx context.Context, key string, r io.Reader) error {
	if h := s.putHook.Load(); h != nil {
		(*h)(key)
	}
	if s.failing(key) {
		return errPut
	}
	return s.Store.Put(ctx, key, r)
}

func (s *failingStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	if h := s.putHook.Load(); h != nil {
		(*h)(key)
	}
	if s.failing(key) {
		return errPut
	}
	return s.Store.PutIfNotExist(ctx, key, r)
}

func (s *failingStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	if h := s.putHook.Load(); h != nil {
		(*h)(key)
	}
	if s.failing(key) {
		return errPut
	}
	return s.Store.PutIfVersion(ctx, key, r, version)
}

// Get counts every call in gets and, when getHook is set, calls it first;
// an error from the hook fails the Get.
func (s *failingStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s.gets.Add(1)
	if h := s.getHook.Load(); h != nil {
		if err := (*h)(ctx, key); err != nil {
			return nil, err
		}
	}
	return s.reads().Get(ctx, key)
}

// GetVersioned counts and hooks like Get.
func (s *failingStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	s.gets.Add(1)
	if h := s.getHook.Load(); h != nil {
		if err := (*h)(ctx, key); err != nil {
			return nil, "", err
		}
	}
	return s.reads().GetVersioned(ctx, key)
}

// clock is a settable time source.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type fixture struct {
	t       *testing.T
	ctx     context.Context
	eng     engine.Engine
	dataDir string
	store   *failingStore
	meta    *meta.Store
	backups *backup.Service
	mgr     *dbmanager.Manager
	reg     *hrana.Registry
	clock   *clock
	tier    *Tierer
}

func newFixture(t *testing.T, mod func(*Options)) *fixture {
	t.Helper()
	ctx := context.Background()
	eng := enginetest.Engine(t)
	dir := t.TempDir()
	st, err := backup.OpenStore(ctx, "file://"+filepath.Join(dir, "bucket")+"?create_dir=true", 0)
	if err != nil {
		t.Fatal(err)
	}
	ms, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{
		t: t, ctx: ctx, eng: eng, dataDir: filepath.Join(dir, "data"),
		store: &failingStore{Store: st}, meta: ms,
		clock: &clock{t: time.Now()},
	}
	f.backups = backup.NewService(backup.Options{
		Store: f.store, Meta: ms, Engine: eng, DataDir: f.dataDir, NodeID: testNode,
		SyncInterval: 10 * time.Millisecond, SnapshotInterval: time.Hour, Retention: time.Hour,
	})
	f.reg, err = hrana.NewRegistry(hrana.RegistryOptions{Secret: []byte(strings.Repeat("s", 32)), IdleTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	f.mgr = dbmanager.New(eng, f.dataDir, dbmanager.Options{
		IdleTimeout:  time.Hour,
		Prepare:      func(ctx context.Context, id string) error { return f.tier.Prepare(ctx, id) },
		OnOpen:       f.backups.Start,
		BeforeClose:  func(id string, _ engine.DB) { f.backups.Stop(id) },
		OnUse:        func(id string) { f.tier.Touch(id) },
		CanIdleClose: f.backups.CaughtUp,
	})
	o := Options{
		Store: ms, Backups: f.backups, Manager: f.mgr, Registry: f.reg, BucketStore: f.store,
		Engine: eng, DataDir: f.dataDir, OffloadAfter: time.Hour, Concurrency: 2, RestoreConcurrency: 2,
		Now: f.clock.now,
	}
	if mod != nil {
		mod(&o)
	}
	f.tier = New(o)
	t.Cleanup(func() {
		f.reg.Close()
		f.tier.Close()
		f.mgr.Close()
		f.backups.Close()
		ms.Close()
		st.Close()
	})
	return f
}

func (f *fixture) create(id string) {
	f.t.Helper()
	if err := f.meta.CreateDatabase(f.ctx, meta.Database{ID: id, CreatedAt: f.clock.now()}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) acquire(id string) *dbmanager.Handle {
	f.t.Helper()
	h, err := f.mgr.Acquire(f.ctx, id, engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		f.t.Fatalf("acquire %s: %v", id, err)
	}
	return h
}

func (f *fixture) exec(h *dbmanager.Handle, sqls ...string) {
	f.t.Helper()
	c, err := h.Connect()
	if err != nil {
		f.t.Fatal(err)
	}
	defer c.Close()
	for _, s := range sqls {
		if _, err := c.Execute(f.ctx, engine.Stmt{SQL: s}, nil); err != nil {
			f.t.Fatalf("%s: %v", s, err)
		}
	}
}

type countSink struct{ n int64 }

func (s *countSink) Begin([]engine.Col) error { return nil }
func (s *countSink) Row(v []engine.Value) error {
	s.n = v[0].Int
	return nil
}

func (f *fixture) count(h *dbmanager.Handle) int64 {
	f.t.Helper()
	c, err := h.Connect()
	if err != nil {
		f.t.Fatal(err)
	}
	defer c.Close()
	var s countSink
	if _, err := c.Execute(f.ctx, engine.Stmt{SQL: "SELECT count(*) FROM t", WantRows: true}, &s); err != nil {
		f.t.Fatal(err)
	}
	return s.n
}

// withRows creates id with a table of n rows and closes it cleanly.
func (f *fixture) withRows(id string, n int) {
	f.t.Helper()
	f.create(id)
	h := f.acquire(id)
	f.exec(h, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < n; i++ {
		f.exec(h, "INSERT INTO t (v) VALUES (randomblob(100))")
	}
	h.Release()
	f.closeDB(id)
}

// closeDB closes id, running its final sync.
func (f *fixture) closeDB(id string) {
	f.t.Helper()
	if err := f.mgr.Exclusive(f.ctx, id, func() error { return nil }); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) row(id string) meta.Database {
	f.t.Helper()
	d, err := f.meta.GetDatabaseIncludingDeleted(f.ctx, id)
	if err != nil {
		f.t.Fatal(err)
	}
	return d
}

func (f *fixture) dir(id string) string { return dbmanager.DBDir(f.dataDir, id) }

func (f *fixture) hasDir(id string) bool {
	_, err := os.Stat(f.dir(id))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Fatal(err)
	}
	return err == nil
}

func (f *fixture) snapshots(id string) []string {
	f.t.Helper()
	objs, err := f.store.List(f.ctx, backup.DBRoot(id)+"/ltx/9/")
	if err != nil {
		f.t.Fatal(err)
	}
	var keys []string
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	return keys
}

func TestOffloadSnapshotsAndRemovesFiles(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 20)
	st, err := f.meta.GetBackupState(f.ctx, "a")
	if err != nil || st.CleanChecksum == nil {
		t.Fatalf("no clean stop: %+v, %v", st, err)
	}
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateOffloaded || d.Offload == nil || d.Offload.TXID != st.TXID || d.Offload.Checksum != *st.CleanChecksum {
		t.Fatalf("row %+v, offload %+v, state %+v", d, d.Offload, st)
	}
	want := backup.LTXKey("a", backup.SnapshotLevel, 1, st.TXID)
	found := false
	for _, k := range f.snapshots("a") {
		found = found || k == want
	}
	if !found {
		t.Fatalf("no %s in %v", want, f.snapshots("a"))
	}
	if f.hasDir("a") {
		t.Fatal("database directory still exists")
	}
	// The manifest carries the offload point.
	rc, err := f.store.Get(f.ctx, backup.ManifestKey("a"))
	if err != nil {
		t.Fatal(err)
	}
	var m backup.Manifest
	err = json.NewDecoder(rc).Decode(&m)
	rc.Close()
	if err != nil || m.OffloadTXID != st.TXID || m.OffloadChecksum == nil || *m.OffloadChecksum != *st.CleanChecksum {
		t.Fatalf("manifest %+v, %v", m, err)
	}
	// The bucket alone restores the database, byte for byte.
	other := t.TempDir()
	res, err := backup.RestoreDBWith(f.ctx, f.store, f.eng, other, "a", nil, backup.RestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.TXID != st.TXID || res.PostApplyChecksum != d.Offload.Checksum {
		t.Fatalf("restore %+v, want txid %d checksum %d", res, st.TXID, d.Offload.Checksum)
	}
	// An offloaded database is not reopened, and a second offload is a no-op.
	if _, err := f.mgr.Acquire(f.ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrOffloaded) {
		t.Fatalf("acquire after offload: %v", err)
	}
	if f.hasDir("a") {
		t.Fatal("acquire recreated the directory")
	}
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatalf("second offload: %v", err)
	}
}

func TestOffloadOpenDatabaseDrainsAndSyncs(t *testing.T) {
	f := newFixture(t, nil)
	f.create("a")
	h := f.acquire("a")
	f.exec(h, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", "INSERT INTO t (v) VALUES ('x')")
	h.Release()
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded {
		t.Fatalf("state %s", d.State)
	}
	if f.hasDir("a") {
		t.Fatal("database directory still exists")
	}
	other := t.TempDir()
	res, err := backup.RestoreDBWith(f.ctx, f.store, f.eng, other, "a", nil, backup.RestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.PostApplyChecksum != f.row("a").Offload.Checksum {
		t.Fatalf("restored checksum %d, offload %d", res.PostApplyChecksum, f.row("a").Offload.Checksum)
	}
}

func TestOffloadStoreFailureChangesNothing(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 5)
	f.store.fail.Store(true)
	if err := f.tier.Offload(f.ctx, "a"); err == nil {
		t.Fatal("offload succeeded with a failing store")
	}
	if d := f.row("a"); d.State != meta.StateActive || d.Offload != nil {
		t.Fatalf("row changed: %+v", d)
	}
	if !f.hasDir("a") {
		t.Fatal("files removed")
	}
	f.store.fail.Store(false)
	h := f.acquire("a")
	defer h.Release()
	if n := f.count(h); n != 5 {
		t.Fatalf("rows = %d", n)
	}
}

// uncleanStop leaves id closed after a final sync that failed: its chain
// exists, its last write is not in the bucket and no clean stop is recorded.
func (f *fixture) uncleanStop(id string) {
	f.t.Helper()
	f.create(id)
	h := f.acquire(id)
	f.exec(h, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, _ := f.meta.GetBackupState(f.ctx, id)
		if st.Chain > 0 {
			break
		}
		if time.Now().After(deadline) {
			f.t.Fatal("no first sync")
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.store.fail.Store(true)
	f.exec(h, "INSERT INTO t (v) VALUES ('unshipped')")
	h.Release()
	f.closeDB(id)
	f.store.fail.Store(false)
	st, err := f.meta.GetBackupState(f.ctx, id)
	if err != nil || st.Chain == 0 || st.CleanChecksum != nil {
		f.t.Fatalf("not an unclean stop: %+v, %v", st, err)
	}
}

func TestOffloadUncleanStop(t *testing.T) {
	f := newFixture(t, nil)
	f.uncleanStop("a")
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateOffloaded || f.hasDir("a") {
		t.Fatalf("state %s, dir %v", d.State, f.hasDir("a"))
	}
	res, n := f.restoredRows("a")
	if res.PostApplyChecksum != d.Offload.Checksum || n != 1 {
		t.Fatalf("restore %+v rows %d, offload %+v", res, n, d.Offload)
	}
}

func TestOffloadUncleanStopBucketDownChangesNothing(t *testing.T) {
	f := newFixture(t, nil)
	f.uncleanStop("a")
	f.store.fail.Store(true)
	if err := f.tier.Offload(f.ctx, "a"); !errors.Is(err, backup.ErrNotClean) {
		t.Fatalf("got %v, want ErrNotClean", err)
	}
	if d := f.row("a"); d.State != meta.StateActive || !f.hasDir("a") {
		t.Fatalf("state %s, dir %v", d.State, f.hasDir("a"))
	}
	f.store.fail.Store(false)
	h := f.acquire("a")
	defer h.Release()
	if n := f.count(h); n != 1 {
		t.Fatalf("rows = %d", n)
	}
}

func TestOffloadFinalSyncFailureChangesNothing(t *testing.T) {
	f := newFixture(t, nil)
	f.create("a")
	h := f.acquire("a")
	f.exec(h, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	// Wait for the first sync, so the chain exists before the outage.
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, _ := f.meta.GetBackupState(f.ctx, "a")
		if st.Chain > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no first sync")
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.store.fail.Store(true)
	f.exec(h, "INSERT INTO t (v) VALUES ('unshipped')")
	h.Release()
	if err := f.tier.Offload(f.ctx, "a"); !errors.Is(err, backup.ErrNotClean) {
		t.Fatalf("got %v, want ErrNotClean", err)
	}
	if d := f.row("a"); d.State != meta.StateActive {
		t.Fatalf("state %s", d.State)
	}
	if !f.hasDir("a") {
		t.Fatal("files removed")
	}
	f.store.fail.Store(false)
	h = f.acquire("a")
	defer h.Release()
	if n := f.count(h); n != 1 {
		t.Fatalf("rows = %d", n)
	}
}

func TestOffloadErrors(t *testing.T) {
	f := newFixture(t, nil)
	if err := f.tier.Offload(f.ctx, "missing"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
	f.withRows("r", 1)
	if err := f.meta.SetState(f.ctx, "r", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Offload(f.ctx, "r"); !errors.Is(err, ErrReleased) {
		t.Fatalf("released: %v", err)
	}
	f.withRows("d", 1)
	if err := f.meta.DeleteDatabase(f.ctx, "d", f.clock.now()); err != nil {
		t.Fatal(err)
	}
	if err := f.tier.Offload(f.ctx, "d"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("deleted: %v", err)
	}
	nb := New(Options{Store: f.meta, Manager: f.mgr, DataDir: f.dataDir})
	if err := nb.Offload(f.ctx, "r"); !errors.Is(err, ErrBackupsDisabled) {
		t.Fatalf("without backups: %v", err)
	}
}

func TestSweepOffloadsOnlyIdleClosedDatabases(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("idle", 3)
	f.create("open")
	hOpen := f.acquire("open")
	f.exec(hOpen, "CREATE TABLE t (v)")
	f.clock.add(2 * time.Hour)
	f.withRows("recent", 3)
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("idle"); d.State != meta.StateOffloaded || f.hasDir("idle") {
		t.Fatalf("idle: state %s, dir %v", d.State, f.hasDir("idle"))
	}
	if d := f.row("open"); d.State != meta.StateActive || !f.hasDir("open") {
		t.Fatalf("open: state %s", d.State)
	}
	if d := f.row("recent"); d.State != meta.StateActive || !f.hasDir("recent") {
		t.Fatalf("recent: state %s", d.State)
	}
	f.exec(hOpen, "INSERT INTO t VALUES (1)")
	hOpen.Release()
}

func TestSweepFlushesTouchesFirst(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 1)
	f.withRows("b", 1)
	// Both rows are old in meta.db; only a has a pending, recent touch.
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.clock.add(2 * time.Hour)
	f.tier.Touch("a")
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateActive {
		t.Fatalf("a: state %s", d.State)
	}
	if d := f.row("b"); d.State != meta.StateOffloaded {
		t.Fatalf("b: state %s", d.State)
	}
	if d := f.row("a"); d.LastUsedAt == nil || !d.LastUsedAt.Equal(f.clock.now().Truncate(time.Millisecond)) {
		t.Fatalf("a: last used %v, want %v", d.LastUsedAt, f.clock.now())
	}
}

// restoredRows restores id from the bucket into a new directory and returns
// the restore result and the row count of table t (-1 without the table).
func (f *fixture) restoredRows(id string) (backup.RestoreResult, int64) {
	f.t.Helper()
	other := f.t.TempDir()
	res, err := backup.RestoreDBWith(f.ctx, f.store, f.eng, other, id, nil, backup.RestoreOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	db, err := f.eng.Open(filepath.Join(other, "dbs", id, "data.db"), engine.OpenOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	defer db.Close()
	c, err := db.Connect()
	if err != nil {
		f.t.Fatal(err)
	}
	defer c.Close()
	var tables countSink
	if _, err := c.Execute(f.ctx, engine.Stmt{SQL: "SELECT count(*) FROM sqlite_schema WHERE name = 't'", WantRows: true}, &tables); err != nil {
		f.t.Fatal(err)
	}
	if tables.n == 0 {
		return res, -1
	}
	var rows countSink
	if _, err := c.Execute(f.ctx, engine.Stmt{SQL: "SELECT count(*) FROM t", WantRows: true}, &rows); err != nil {
		f.t.Fatal(err)
	}
	return res, rows.n
}

func TestOffloadNeverOpenedDatabase(t *testing.T) {
	f := newFixture(t, nil)
	f.create("never")
	if err := f.tier.Offload(f.ctx, "never"); err != nil {
		t.Fatal(err)
	}
	d := f.row("never")
	if d.State != meta.StateOffloaded || d.Offload == nil || f.hasDir("never") {
		t.Fatalf("row %+v, dir %v", d, f.hasDir("never"))
	}
	// The internal open is not a use.
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("never"); d.LastUsedAt != nil {
		t.Fatalf("internal open recorded a use: %v", d.LastUsedAt)
	}
	res, n := f.restoredRows("never")
	if res.TXID != d.Offload.TXID || res.PostApplyChecksum != d.Offload.Checksum || n != -1 {
		t.Fatalf("restore %+v rows %d, offload %+v", res, n, d.Offload)
	}
}

func TestSweepOffloadsNeverOpenedDatabase(t *testing.T) {
	f := newFixture(t, nil)
	f.create("never")
	f.clock.add(2 * time.Hour)
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	d := f.row("never")
	if d.State != meta.StateOffloaded || d.LastUsedAt != nil || f.hasDir("never") {
		t.Fatalf("row %+v, last used %v", d, d.LastUsedAt)
	}
}

func TestOffloadNeverOpenedBucketDownChangesNothing(t *testing.T) {
	f := newFixture(t, nil)
	f.create("never")
	f.store.fail.Store(true)
	if err := f.tier.Offload(f.ctx, "never"); err == nil {
		t.Fatal("offload succeeded with a failing store")
	}
	if d := f.row("never"); d.State != meta.StateActive || d.Offload != nil {
		t.Fatalf("row changed: %+v", d)
	}
}

// TestSweepOffloadsUncleanStop covers a database whose final sync failed:
// the sweep reopens it, the replicator catches up once the bucket is back,
// and the offload keeps the write the failed sync missed.
func TestSweepOffloadsUncleanStop(t *testing.T) {
	f := newFixture(t, nil)
	f.uncleanStop("a")
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	before := f.row("a").LastUsedAt
	f.clock.add(2 * time.Hour)
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.State != meta.StateOffloaded || f.hasDir("a") {
		t.Fatalf("state %s, dir %v", d.State, f.hasDir("a"))
	}
	if d.LastUsedAt == nil || before == nil || !d.LastUsedAt.Equal(*before) {
		t.Fatalf("internal open moved last use: %v -> %v", before, d.LastUsedAt)
	}
	res, n := f.restoredRows("a")
	if res.PostApplyChecksum != d.Offload.Checksum || n != 1 {
		t.Fatalf("restore %+v rows %d, offload %+v", res, n, d.Offload)
	}
}

func TestSweepDisabled(t *testing.T) {
	f := newFixture(t, func(o *Options) { o.OffloadAfter = 0 })
	f.withRows("a", 1)
	f.clock.add(1000 * time.Hour)
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateActive {
		t.Fatalf("state %s", d.State)
	}
	if f.tier.Enabled() {
		t.Fatal("enabled with OffloadAfter 0")
	}
}

func TestCleanLeftovers(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("off", 2)
	f.withRows("act", 2)
	// A crash between marking the row offloaded and removing the files.
	if err := f.meta.MarkOffloaded(f.ctx, "off", meta.OffloadPoint{TXID: 1, Checksum: 1}); err != nil {
		t.Fatal(err)
	}
	// Leftovers of crashed restores.
	for _, name := range []string{"restore-0123.db", "restore-0123.db-ltx", "restore-0123.db-wal"} {
		if err := os.WriteFile(filepath.Join(f.dir("act"), name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.tier.CleanLeftovers(f.ctx); err != nil {
		t.Fatal(err)
	}
	if f.hasDir("off") {
		t.Fatal("files of the offloaded row remain")
	}
	ents, err := os.ReadDir(f.dir("act"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range ents {
		names = append(names, e.Name())
		if strings.HasPrefix(e.Name(), "restore-") {
			t.Fatalf("restore leftover %s remains", e.Name())
		}
	}
	if _, err := os.Stat(filepath.Join(f.dir("act"), "data.db")); err != nil {
		t.Fatalf("active database file removed: %v (dir has %v)", err, names)
	}
	h := f.acquire("act")
	defer h.Release()
	if n := f.count(h); n != 2 {
		t.Fatalf("rows = %d", n)
	}
}

// TestSweepOffloadSkipsDatabaseUsedAfterListing covers a database opened and
// closed after the sweep listed it: the check under Exclusive sees its
// pending touch and leaves it.
func TestSweepOffloadSkipsDatabaseUsedAfterListing(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 1)
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.clock.add(2 * time.Hour)
	idleBefore := f.clock.now().Add(-time.Hour)
	h := f.acquire("a")
	h.Release()
	if err := f.tier.offload(f.ctx, "a", idleBefore); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateActive || !f.hasDir("a") {
		t.Fatalf("state %s, dir %v", d.State, f.hasDir("a"))
	}
}

// TestSweepSkipsDatabaseOpenedDuringPrepare: a client opens the database
// while the sweep's offload has it open to bring it to a clean stop, so the
// sweep leaves it open, without draining it, and its last use advances when
// it closes.
func TestSweepSkipsDatabaseOpenedDuringPrepare(t *testing.T) {
	f := newFixture(t, nil)
	f.uncleanStop("a")
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	before := f.row("a").LastUsedAt
	f.clock.add(2 * time.Hour)
	var opened atomic.Bool
	afterPrepareOpen = func(id string) {
		h := f.acquire(id)
		h.Release()
		opened.Store(true)
	}
	t.Cleanup(func() { afterPrepareOpen = nil })
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	if !opened.Load() {
		t.Fatal("prepare did not open the database")
	}
	if d := f.row("a"); d.State != meta.StateActive || !f.hasDir("a") {
		t.Fatalf("state %s, dir %v", d.State, f.hasDir("a"))
	}
	if !f.mgr.ClientOpen("a") {
		t.Fatal("the sweep closed a database a client opened")
	}
	f.closeDB("a")
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	d := f.row("a")
	if d.LastUsedAt == nil || before == nil || !d.LastUsedAt.After(*before) {
		t.Fatalf("last use %v -> %v", before, d.LastUsedAt)
	}
}

func TestSweepOffloadTimeout(t *testing.T) {
	f := newFixture(t, nil)
	f.uncleanStop("a")
	if err := f.tier.FlushTouches(f.ctx); err != nil {
		t.Fatal(err)
	}
	f.clock.add(2 * time.Hour)
	old := sweepOffloadTimeout
	sweepOffloadTimeout = 50 * time.Millisecond
	t.Cleanup(func() { sweepOffloadTimeout = old })
	// A client holding a handle with an open write transaction keeps the
	// database from closing, so only the timeout ends the offload.
	var held atomic.Bool
	afterPrepareOpen = func(id string) {
		if held.Swap(true) {
			return
		}
		h := f.acquire(id)
		c, err := h.Connect()
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := c.Execute(f.ctx, engine.Stmt{SQL: "BEGIN IMMEDIATE"}, nil); err != nil {
			t.Error(err)
		}
		if _, err := c.Execute(f.ctx, engine.Stmt{SQL: "INSERT INTO t (v) VALUES ('pending')"}, nil); err != nil {
			t.Error(err)
		}
		t.Cleanup(func() { c.Execute(f.ctx, engine.Stmt{SQL: "ROLLBACK"}, nil); c.Close(); h.Release() })
	}
	t.Cleanup(func() { afterPrepareOpen = nil })
	start := time.Now()
	if err := f.tier.Sweep(f.ctx); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("sweep took %v", d)
	}
	if d := f.row("a"); d.State != meta.StateActive {
		t.Fatalf("state %s", d.State)
	}
}

func TestFailedMarkRewritesManifest(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 1)
	// Deleting the row after the manifest with the point is written makes
	// MarkOffloaded fail.
	beforeMark = func(id string) {
		if err := f.meta.DeleteDatabase(f.ctx, id, f.clock.now()); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { beforeMark = nil })
	if err := f.tier.Offload(f.ctx, "a"); err == nil {
		t.Fatal("offload succeeded")
	}
	rc, err := f.store.Get(f.ctx, backup.ManifestKey("a"))
	if err != nil {
		t.Fatal(err)
	}
	var m backup.Manifest
	err = json.NewDecoder(rc).Decode(&m)
	rc.Close()
	if err != nil || m.OffloadTXID != 0 || m.OffloadChecksum != nil || m.DeletedAt == nil {
		t.Fatalf("manifest %+v, %v", m, err)
	}
}

func TestOffloadCounters(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 2)
	f.store.fail.Store(true)
	if err := f.tier.Offload(f.ctx, "a"); err == nil {
		t.Fatal("offload succeeded with a failing store")
	}
	if st := f.tier.Stats(); st.OffloadFailures != 1 || st.Offloads != 0 {
		t.Fatalf("after a failed offload: %+v", st)
	}
	f.store.fail.Store(false)
	if err := f.tier.Offload(f.ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if st := f.tier.Stats(); st.OffloadFailures != 1 || st.Offloads != 1 {
		t.Fatalf("after an offload: %+v", st)
	}
}

func TestOffloadFailureCountExclusions(t *testing.T) {
	t.Run("unavailable", func(t *testing.T) {
		f := newFixture(t, nil)
		// An unclean stop makes the offload open the database first.
		f.uncleanStop("a")
		err := f.mgr.Exclusive(f.ctx, "a", func() error { return f.tier.Offload(f.ctx, "a") })
		if !errors.Is(err, dbmanager.ErrUnavailable) {
			t.Fatalf("offload of a held id: %v", err)
		}
		if st := f.tier.Stats(); st.OffloadFailures != 0 {
			t.Fatalf("refusal counted: %+v", st)
		}
	})
	t.Run("manager closed", func(t *testing.T) {
		f := newFixture(t, nil)
		// An unclean stop makes the offload open the database first.
		f.uncleanStop("a")
		if err := f.mgr.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.tier.Offload(f.ctx, "a"); !errors.Is(err, dbmanager.ErrClosed) {
			t.Fatalf("offload after the manager closed: %v", err)
		}
		if st := f.tier.Stats(); st.OffloadFailures != 0 {
			t.Fatalf("shutdown counted: %+v", st)
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		f := newFixture(t, nil)
		f.withRows("a", 1)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		f.store.fail.Store(true)
		hook := func(string) { cancel() }
		f.store.putHook.Store(&hook)
		if err := f.tier.Offload(ctx, "a"); err == nil {
			t.Fatal("offload succeeded with a failing store")
		}
		if ctx.Err() == nil {
			t.Fatal("the put hook did not run")
		}
		if st := f.tier.Stats(); st.OffloadFailures != 0 {
			t.Fatalf("cancellation counted: %+v", st)
		}
	})
}

// A sweep's offload of a database a client opened after the listing skips
// it instead of closing the client's streams; an admin offload is forced.
func TestSweepOffloadSkipsDatabaseOpenedSinceListing(t *testing.T) {
	f := newFixture(t, nil)
	f.withRows("a", 1)
	// The database was idle when listed; a client opens it before the
	// offload closes it. The idle bound lies after the client's touch, so
	// only the open shows the use.
	idleBefore := f.clock.now().Add(time.Hour)
	h := f.acquire("a")
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
		defer cancel()
		done <- f.tier.offload(ctx, "a", idleBefore)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("offload: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("offload waited for the client's handle")
	}
	if d := f.row("a"); d.State != meta.StateActive {
		t.Fatalf("row %+v", d)
	}
	if n := f.count(h); n != 1 {
		t.Fatalf("client read %d rows", n)
	}
	h.Release()
	// With no client open, the same offload runs.
	f.closeDB("a")
	if err := f.tier.offload(f.ctx, "a", idleBefore); err != nil {
		t.Fatal(err)
	}
	if d := f.row("a"); d.State != meta.StateOffloaded {
		t.Fatalf("row %+v, want offloaded", d)
	}
}
