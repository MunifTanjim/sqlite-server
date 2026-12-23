package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// failStore fails every Put while fail is set, and the next failNext Puts,
// without reading the body.
type failStore struct {
	Store
	fail     atomic.Bool
	failNext atomic.Int32
	failKey  atomic.Pointer[func(string) bool]
	// failEncode makes the encoder of every Put fail, as a bug in reading
	// or encoding pages would, so the error is not a store error.
	failEncode atomic.Bool
}

// failPut makes Put fail for keys that match.
func (s *failStore) failPut(match func(key string) bool) { s.failKey.Store(&match) }

func (s *failStore) Put(ctx context.Context, key string, r io.Reader) error {
	if f := s.failKey.Load(); f != nil && (*f)(key) {
		return errors.New("injected put failure")
	}
	if pr, ok := r.(*io.PipeReader); ok && s.failEncode.Load() {
		pr.CloseWithError(errors.New("injected encoder failure"))
		return errors.New("upload aborted")
	}
	if s.fail.Load() || s.failNext.Add(-1) >= 0 {
		return errors.New("injected put failure")
	}
	return s.Store.Put(ctx, key, r)
}

type harness struct {
	t        *testing.T
	eng      engine.Engine
	dataDir  string
	metaPath string
	store    *failStore
	meta     *meta.Store
	svc      *Service
}

func setVar[T any](t *testing.T, p *T, v T) {
	old := *p
	*p = v
	t.Cleanup(func() { *p = old })
}

// setCheckpointThreshold changes checkpointThreshold under the replicator's
// lock, which Sync holds while reading it, so the runner's own syncs cannot
// race the write. It returns the previous value.
func (h *harness) setCheckpointThreshold(id string, n int64) int64 {
	h.t.Helper()
	r := h.rep(id)
	r.mu.Lock()
	defer r.mu.Unlock()
	old := checkpointThreshold
	checkpointThreshold = n
	return old
}

func newHarness(t *testing.T, opt func(*Options)) *harness {
	t.Helper()
	setVar(t, &retryMin, 5*time.Millisecond)
	setVar(t, &retryMax, 20*time.Millisecond)
	eng := enginetest.Engine(t)
	dir := t.TempDir()
	st, err := OpenStore(context.Background(), "file://"+filepath.Join(dir, "bucket")+"?create_dir=true", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	metaPath := filepath.Join(dir, "meta.db")
	ms, err := meta.Open(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ms.Close() })
	h := &harness{t: t, eng: eng, dataDir: filepath.Join(dir, "data"), metaPath: metaPath, store: &failStore{Store: st}, meta: ms}
	o := Options{
		Store: h.store, Meta: ms, Engine: eng, DataDir: h.dataDir,
		SyncInterval: 10 * time.Millisecond, SnapshotInterval: time.Hour, Retention: time.Hour,
	}
	if opt != nil {
		opt(&o)
	}
	h.svc = NewService(o)
	t.Cleanup(func() { h.svc.Close() })
	return h
}

func (h *harness) dbPath(id string) string { return filepath.Join(h.dataDir, "dbs", id, "data.db") }

// open opens the database like the manager does and starts replication.
func (h *harness) open(id string) engine.DB {
	h.t.Helper()
	return h.openWith(id, engine.OpenOptions{ManualCheckpoint: true})
}

func (h *harness) openWith(id string, opts engine.OpenOptions) engine.DB {
	h.t.Helper()
	if err := os.MkdirAll(filepath.Dir(h.dbPath(id)), 0o700); err != nil {
		h.t.Fatal(err)
	}
	db, err := h.eng.Open(h.dbPath(id), opts)
	if err != nil {
		h.t.Fatal(err)
	}
	h.svc.Start(id, db)
	return db
}

// close stops replication and closes the database like the manager does.
// close stops replication, waits for the close-time maintenance it queued,
// and closes the database.
func (h *harness) close(id string, db engine.DB) {
	h.t.Helper()
	h.svc.Stop(id)
	waitFor(h.t, "close-time maintenance of "+id, func() bool {
		h.svc.mu.Lock()
		defer h.svc.mu.Unlock()
		return h.svc.maint[id] == nil
	})
	if err := db.Close(); err != nil {
		h.t.Fatal(err)
	}
}

// stop stops replication and closes the database without waiting for
// close-time maintenance.
func (h *harness) stop(id string, db engine.DB) {
	h.t.Helper()
	h.svc.Stop(id)
	if err := db.Close(); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) conn(db engine.DB) engine.Conn {
	h.t.Helper()
	c, err := db.Connect()
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { c.Close() })
	return c
}

// sync runs one sync of id's replicator.
func (h *harness) sync(id string) {
	h.t.Helper()
	if err := h.rep(id).Sync(context.Background()); err != nil {
		h.t.Fatalf("sync: %v", err)
	}
}

func (h *harness) rep(id string) *walReplicator {
	h.t.Helper()
	h.svc.mu.Lock()
	defer h.svc.mu.Unlock()
	ru := h.svc.reps[id]
	if ru == nil {
		h.t.Fatalf("no replicator for %s", id)
	}
	return ru.rep
}

func (h *harness) state(id string) meta.BackupState {
	h.t.Helper()
	st, err := h.meta.GetBackupState(context.Background(), id)
	if err != nil {
		h.t.Fatal(err)
	}
	return st
}

type ltxKey struct{ min, max uint64 }

func (h *harness) keys(id string, level int) []ltxKey {
	h.t.Helper()
	objs, err := h.store.List(context.Background(), fmt.Sprintf("%s/ltx/%d/", DBRoot(id), level))
	if err != nil {
		h.t.Fatal(err)
	}
	var out []ltxKey
	for _, o := range objs {
		_, min, max, ok := ParseLTXKey(o.Key)
		if !ok {
			h.t.Fatalf("bad key %s", o.Key)
		}
		out = append(out, ltxKey{min, max})
	}
	return out
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// abandon drops id's replicator without a final sync or checkpoint, as a
// crash would.
func (s *Service) abandon(id string) {
	s.mu.Lock()
	ru := s.reps[id]
	delete(s.reps, id)
	s.mu.Unlock()
	close(ru.stop)
	ru.cancel()
	<-ru.done
	ru.rep.mu.Lock()
	ru.rep.closed = true
	ru.rep.closeConns()
	ru.rep.mu.Unlock()
}

// restoreLatest applies the newest snapshot and the level-0 files after it
// into a new file and returns its path.
func restoreLatest(t *testing.T, st Store, id string) string {
	t.Helper()
	ctx := context.Background()
	objs, err := st.List(ctx, DBRoot(id)+"/ltx/")
	if err != nil {
		t.Fatal(err)
	}
	var snap string
	var snapMax uint64
	l0 := map[uint64]string{}
	for _, o := range objs {
		level, min, max, ok := ParseLTXKey(o.Key)
		if !ok {
			t.Fatalf("bad key %s", o.Key)
		}
		switch level {
		case SnapshotLevel:
			if min != 1 {
				t.Fatalf("snapshot %s does not start at 1", o.Key)
			}
			if max >= snapMax {
				snap, snapMax = o.Key, max
			}
		case 0:
			if min != max {
				t.Fatalf("level-0 file %s spans several txids", o.Key)
			}
			l0[min] = o.Key
		}
	}
	if snap == "" {
		t.Fatal("no snapshot")
	}
	out := filepath.Join(t.TempDir(), "restored.db")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	apply := func(key string) LTXInfo {
		rc, err := st.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		info, err := ApplyLTX(f, rc)
		if err != nil {
			t.Fatalf("apply %s: %v", key, err)
		}
		return info
	}
	base := apply(snap)
	var later []uint64
	for txid := range l0 {
		if txid > snapMax {
			later = append(later, txid)
		}
	}
	sort.Slice(later, func(i, j int) bool { return later[i] < later[j] })
	next := snapMax + 1
	for _, txid := range later {
		if txid != next {
			t.Fatalf("gap in level 0: want txid %d, got %d", next, txid)
		}
		if info := apply(l0[txid]); info.PageSize != base.PageSize {
			t.Fatalf("page size %d in txid %d, snapshot has %d", info.PageSize, txid, base.PageSize)
		}
		next++
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	return out
}

// dump returns every row of every table, in rowid order.
func dump(t *testing.T, c engine.Conn) map[string][][]engine.Value {
	t.Helper()
	ctx := context.Background()
	var tables valueSink
	if _, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name", WantRows: true}, &tables); err != nil {
		t.Fatal(err)
	}
	out := map[string][][]engine.Value{}
	for _, r := range tables.rows {
		var rows valueSink
		if _, err := c.Execute(ctx, engine.Stmt{SQL: fmt.Sprintf("SELECT * FROM %q ORDER BY rowid", r[0].Text), WantRows: true}, &rows); err != nil {
			t.Fatal(err)
		}
		out[r[0].Text] = rows.rows
	}
	return out
}

// openRestored opens a restored file and checks its integrity.
func openRestored(t *testing.T, eng engine.Engine, path string) engine.Conn {
	t.Helper()
	db, err := eng.Open(path, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	var s valueSink
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA integrity_check", WantRows: true}, &s); err != nil {
		t.Fatal(err)
	}
	if len(s.rows) != 1 || s.rows[0][0].Text != "ok" {
		t.Fatalf("integrity_check: %+v", s.rows)
	}
	return c
}

func (h *harness) assertRestoreMatches(id string, local engine.Conn) {
	h.t.Helper()
	got := dump(h.t, openRestored(h.t, h.eng, restoreLatest(h.t, h.store, id)))
	want := dump(h.t, local)
	if !reflect.DeepEqual(got, want) {
		h.t.Fatalf("restored database differs from local: %d tables vs %d", len(got), len(want))
	}
}

func TestFirstSyncUploadsSnapshot(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	defer h.close("a", db)

	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
	if got := h.keys("a", SnapshotLevel); got[0] != (ltxKey{1, 1}) {
		t.Fatalf("snapshot = %+v", got)
	}
	h.sync("a")
	if got := h.keys("a", 0); len(got) != 0 {
		t.Fatalf("level 0 before any write = %+v", got)
	}

	c := h.conn(db)
	exec(t, c, "CREATE TABLE t AS SELECT 1 AS x")
	h.sync("a")
	if got := h.keys("a", 0); len(got) != 1 || got[0] != (ltxKey{2, 2}) {
		t.Fatalf("level 0 after a write = %+v", got)
	}
	if st := h.state("a"); st.Chain != 1 || st.TXID != 2 {
		t.Fatalf("state = %+v", st)
	}
	h.assertRestoreMatches("a", c)
}

func TestRestoreMatchesLocal(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		var sql string
		switch rng.Intn(4) {
		case 0, 1:
			sql = fmt.Sprintf("INSERT INTO t (v) VALUES (hex(randomblob(%d)))", 1+rng.Intn(3000))
		case 2:
			sql = fmt.Sprintf("UPDATE t SET v = hex(randomblob(%d)) WHERE id = %d", 1+rng.Intn(3000), 1+rng.Intn(i+1))
		default:
			sql = fmt.Sprintf("DELETE FROM t WHERE id = %d", 1+rng.Intn(i+1))
		}
		exec(t, c, sql)
	}
	h.sync("a")
	h.assertRestoreMatches("a", c)
}

func TestConcurrentWritesSurviveCheckpoints(t *testing.T) {
	setVar(t, &checkpointThreshold, 20)
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, w INTEGER, v TEXT)")

	const writers, inserts, perTx = 4, 2000, 5
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wc := h.conn(db)
		wc.SetBusyTimeout(50 * time.Millisecond)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			ins := engine.Stmt{
				SQL:  "INSERT INTO t (w, v) VALUES (?, hex(randomblob(100)))",
				Args: []engine.Value{{Kind: engine.KindInt, Int: int64(w)}},
			}
			// Transactions of perTx inserts keep the fsync count, hence the
			// run time, down. SQLite's busy handler does not queue writers
			// fairly, so BEGIN IMMEDIATE is retried until it gets the lock.
			for i := 0; i < inserts; i += perTx {
				for {
					_, err := wc.Execute(ctx, engine.Stmt{SQL: "BEGIN IMMEDIATE"}, nil)
					if err == nil {
						break
					}
					if !isBusy(err) {
						errs <- fmt.Errorf("writer %d: %w", w, err)
						return
					}
					time.Sleep(time.Millisecond)
				}
				for j := 0; j < perTx; j++ {
					if _, err := wc.Execute(ctx, ins, nil); err != nil {
						errs <- fmt.Errorf("writer %d insert %d: %w", w, i+j, err)
						return
					}
				}
				if _, err := wc.Execute(ctx, engine.Stmt{SQL: "COMMIT"}, nil); err != nil {
					errs <- fmt.Errorf("writer %d commit: %w", w, err)
					return
				}
				// Clients pause between requests; writers retrying in a
				// tight loop would starve every other lock waiter.
				time.Sleep(time.Millisecond)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n := h.rep("a").checkpoints.Load(); n == 0 {
		t.Fatal("no checkpoint ran during the writes")
	}
	h.svc.Stop("a")
	if n := queryInt(t, c, "SELECT count(*) FROM t"); n != writers*inserts {
		t.Fatalf("count = %d", n)
	}
	h.assertRestoreMatches("a", c)
	c.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCleanStopResumesChain(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	h.sync("a")
	c.Close()
	h.close("a", db)

	before := h.state("a")
	if before.CleanChecksum == nil {
		t.Fatalf("clean stop did not store a checksum: %+v", before)
	}
	snaps := len(h.keys("a", SnapshotLevel))

	db = h.open("a")
	defer h.close("a", db)
	c = h.conn(db)
	exec(t, c, "INSERT INTO t (v) VALUES ('two')")
	h.sync("a")

	if got := len(h.keys("a", SnapshotLevel)); got != snaps {
		t.Fatalf("snapshots = %d, want %d", got, snaps)
	}
	after := h.state("a")
	if after.Chain != before.Chain || after.TXID != before.TXID+1 {
		t.Fatalf("before %+v, after %+v", before, after)
	}
	l0 := h.keys("a", 0)
	if last := l0[len(l0)-1]; last.min != before.TXID+1 {
		t.Fatalf("level 0 = %+v, want txid %d", l0, before.TXID+1)
	}
	h.assertRestoreMatches("a", c)
}

// TestCrashResume drops the replicator without a final sync, then starts a
// new one. With the database still open the WAL is intact. Closing it makes
// SQLite checkpoint and delete the WAL, so the next replicator cannot verify
// its position.
func TestCrashResume(t *testing.T) {
	for _, tc := range []struct {
		name    string
		keepWAL bool
	}{
		{"wal intact", true},
		{"wal deleted", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil)
			db := h.open("a")
			c := h.conn(db)
			exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
			exec(t, c, "INSERT INTO t (v) VALUES ('shipped')")
			h.sync("a")
			h.svc.abandon("a")
			exec(t, c, "INSERT INTO t (v) VALUES ('not shipped')")
			before := h.state("a")
			snaps := len(h.keys("a", SnapshotLevel))

			path := h.dbPath("a")
			if tc.keepWAL {
				h.svc.Start("a", db)
			} else {
				c.Close()
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("WAL still present: %v", err)
				}
				db = h.open("a")
				c = h.conn(db)
			}
			defer h.close("a", db)
			h.sync("a")

			after := h.state("a")
			gotSnaps := len(h.keys("a", SnapshotLevel))
			if tc.keepWAL {
				if gotSnaps != snaps || after.Chain != before.Chain || after.TXID != before.TXID+1 {
					t.Fatalf("snapshots %d -> %d, chain %d -> %d, txid %d -> %d", snaps, gotSnaps, before.Chain, after.Chain, before.TXID, after.TXID)
				}
			} else {
				if gotSnaps != snaps+1 || after.Chain != before.Chain+1 || after.TXID != before.TXID+1 {
					t.Fatalf("snapshots %d -> %d, chain %d -> %d, txid %d -> %d", snaps, gotSnaps, before.Chain, after.Chain, before.TXID, after.TXID)
				}
			}
			if n := queryInt(t, c, "SELECT count(*) FROM t"); n != 2 {
				t.Fatalf("local count = %d", n)
			}
			h.assertRestoreMatches("a", c)
		})
	}
}

// crashImage copies id's database files, as a crash leaves them, into a new
// data dir. It returns a harness over that dir that shares h's store and meta
// store.
func (h *harness) crashImage(id string) *harness {
	h.t.Helper()
	n := *h
	n.dataDir = filepath.Join(h.t.TempDir(), "data")
	if err := os.MkdirAll(filepath.Dir(n.dbPath(id)), 0o700); err != nil {
		h.t.Fatal(err)
	}
	for _, sfx := range []string{"", "-wal", "-shm"} {
		b, err := os.ReadFile(h.dbPath(id) + sfx)
		if err != nil {
			h.t.Fatal(err)
		}
		if err := os.WriteFile(n.dbPath(id)+sfx, b, 0o600); err != nil {
			h.t.Fatal(err)
		}
	}
	o := h.svc.o
	o.DataDir = n.dataDir
	n.svc = NewService(o)
	h.t.Cleanup(func() { n.svc.Close() })
	return &n
}

// TestCrashResumeContinuesChain restarts from a crash image whose WAL holds
// commits that were never shipped. Opening it must keep the WAL so the
// replicator verifies its saved position and continues the chain.
func TestCrashResumeContinuesChain(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	t.Cleanup(func() { db.Close() })
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 3; i++ {
		exec(t, c, "INSERT INTO t (v) VALUES ('shipped')")
	}
	h.sync("a")
	h.svc.abandon("a")
	for i := 0; i < 3; i++ {
		exec(t, c, "INSERT INTO t (v) VALUES ('not shipped')")
	}
	saved := h.state("a")
	if saved.CleanChecksum != nil {
		t.Fatalf("state %+v has a clean checksum", saved)
	}
	snaps := len(h.keys("a", SnapshotLevel))
	l0 := len(h.keys("a", 0))

	n := h.crashImage("a")
	ndb := n.open("a")
	defer n.close("a", ndb)
	nc := n.conn(ndb)
	n.sync("a")

	if got := len(n.keys("a", SnapshotLevel)); got != snaps {
		t.Fatalf("snapshots = %d, want %d", got, snaps)
	}
	keys := n.keys("a", 0)
	if len(keys) != l0+1 || keys[len(keys)-1].min != saved.TXID+1 {
		t.Fatalf("level 0 = %+v, want one new file at txid %d", keys, saved.TXID+1)
	}
	if after := n.state("a"); after.Chain != saved.Chain {
		t.Fatalf("chain %d -> %d", saved.Chain, after.Chain)
	}
	if got := queryInt(t, nc, "SELECT count(*) FROM t"); got != 6 {
		t.Fatalf("local count = %d, want 6", got)
	}
	n.assertRestoreMatches("a", nc)
}

func TestStoreOutageRecovers(t *testing.T) {
	t.Run("catch up", func(t *testing.T) {
		h := newHarness(t, nil)
		db := h.open("a")
		defer h.close("a", db)
		c := h.conn(db)
		waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })

		h.store.fail.Store(true)
		exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
		for i := 0; i < 50; i++ {
			exec(t, c, "INSERT INTO t (v) VALUES (hex(randomblob(500)))")
		}
		waitFor(t, "status error", func() bool {
			st, err := h.svc.Status(context.Background(), "a")
			return err == nil && st.LastError != "" && st.LastErrorAt != nil
		})
		chain := h.state("a").Chain

		h.store.fail.Store(false)
		waitFor(t, "catch up", func() bool { return len(h.keys("a", 0)) > 0 })
		h.sync("a")
		if st := h.state("a"); st.Chain != chain {
			t.Fatalf("chain %d -> %d", chain, st.Chain)
		}
		h.assertRestoreMatches("a", c)
	})

	t.Run("wal limit", func(t *testing.T) {
		setVar(t, &outageWALLimit, 64<<10)
		setVar(t, &outageMinDuration, 50*time.Millisecond)
		h := newHarness(t, nil)
		db := h.open("a")
		defer h.close("a", db)
		c := h.conn(db)
		waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 && h.state("a").Chain != 0 })
		chain := h.state("a").Chain

		h.store.fail.Store(true)
		exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
		for i := 0; i < 100; i++ {
			exec(t, c, "INSERT INTO t (v) VALUES (hex(randomblob(2000)))")
		}
		waitFor(t, "chain break", func() bool {
			r := h.rep("a")
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.broken
		})
		exec(t, c, "INSERT INTO t (v) VALUES ('after break')")

		h.store.fail.Store(false)
		waitFor(t, "new chain", func() bool { return h.state("a").Chain == chain+1 })
		if got := len(h.keys("a", SnapshotLevel)); got != 2 {
			t.Fatalf("snapshots = %d", got)
		}
		h.sync("a")
		h.assertRestoreMatches("a", c)
	})
}

func TestSnapshotInterval(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SnapshotInterval = 50 * time.Millisecond })
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	waitFor(t, "second snapshot", func() bool {
		exec(t, c, "INSERT INTO t (v) VALUES ('x')")
		return len(h.keys("a", SnapshotLevel)) >= 2
	})
	h.sync("a")
	h.assertRestoreMatches("a", c)
}

func TestNoHelperTables(t *testing.T) {
	setVar(t, &checkpointThreshold, 5)
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 50; i++ {
		exec(t, c, "INSERT INTO t (v) VALUES (hex(randomblob(500)))")
		h.sync("a")
	}
	if h.rep("a").checkpoints.Load() == 0 {
		t.Fatal("no checkpoint ran")
	}
	c.Close()
	h.close("a", db)

	db, err := h.eng.Open(h.dbPath("a"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c = h.conn(db)
	var s valueSink
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT name FROM sqlite_schema ORDER BY name", WantRows: true}, &s); err != nil {
		t.Fatal(err)
	}
	if len(s.rows) != 1 || s.rows[0][0].Text != "t" {
		t.Fatalf("sqlite_schema = %+v", s.rows)
	}
}

func TestStatusNeverReplicated(t *testing.T) {
	h := newHarness(t, nil)
	st, err := h.svc.Status(context.Background(), "nope")
	if err != nil || !st.Enabled || st.Replicating || st.Chain != 0 || st.TXID != 0 || st.LastSyncAt != nil {
		t.Fatalf("status = %+v, %v", st, err)
	}
}

func (h *harness) broken(id string) bool {
	r := h.rep(id)
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.broken
}

func (h *harness) lastErr(id string) string {
	r := h.rep(id)
	r.errMu.Lock()
	defer r.errMu.Unlock()
	return r.lastErr
}

func TestOutageLimitNeedsOutageAndBacklog(t *testing.T) {
	t.Run("transient failure with a large shipped WAL", func(t *testing.T) {
		setVar(t, &outageWALLimit, 64<<10)
		setVar(t, &outageMinDuration, 0)
		h := newHarness(t, nil)
		db := h.open("a")
		defer h.close("a", db)
		c := h.conn(db)
		exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
		exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 100) INSERT INTO t (v) SELECT randomblob(3000) FROM n")
		h.sync("a")
		if st, err := os.Stat(h.dbPath("a") + "-wal"); err != nil || st.Size() <= outageWALLimit {
			t.Fatalf("WAL is not above the limit: %v, %v", st, err)
		}
		before := h.state("a")

		h.store.failNext.Store(1)
		exec(t, c, "INSERT INTO t (v) VALUES (x'01')")
		waitFor(t, "recovery", func() bool { return h.state("a").TXID > before.TXID })
		if h.lastErr("a") == "" {
			t.Fatal("no Put failed")
		}
		if h.broken("a") || h.state("a").Chain != before.Chain {
			t.Fatalf("chain broken by one transient failure: %+v", h.state("a"))
		}
		h.assertRestoreMatches("a", c)
	})

	t.Run("short outage with a large backlog", func(t *testing.T) {
		setVar(t, &outageWALLimit, 64<<10)
		setVar(t, &outageMinDuration, time.Hour)
		h := newHarness(t, nil)
		db := h.open("a")
		defer h.close("a", db)
		c := h.conn(db)
		waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 && h.state("a").Chain != 0 })
		chain := h.state("a").Chain

		h.store.fail.Store(true)
		exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
		exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 100) INSERT INTO t (v) SELECT randomblob(3000) FROM n")
		waitFor(t, "failure", func() bool { return h.lastErr("a") != "" })
		time.Sleep(100 * time.Millisecond) // several failed attempts
		if h.broken("a") {
			t.Fatal("chain broken before the outage lasted outageMinDuration")
		}
		h.store.fail.Store(false)
		waitFor(t, "catch up", func() bool { return len(h.keys("a", 0)) > 0 })
		h.sync("a")
		if st := h.state("a"); st.Chain != chain {
			t.Fatalf("chain %d -> %d", chain, st.Chain)
		}
		h.assertRestoreMatches("a", c)
	})
}

func TestNewChainStartsAboveStoredTXIDs(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	h.sync("a")
	txid := h.state("a").TXID
	// A level-0 file whose state was never saved, as after a crash.
	orphan := LTXKey("a", 0, txid+1, txid+1)
	if err := h.store.Put(context.Background(), orphan, strings.NewReader("orphan")); err != nil {
		t.Fatal(err)
	}
	h.svc.abandon("a")
	exec(t, c, "INSERT INTO t (v) VALUES ('x')")
	c.Close()
	if err := db.Close(); err != nil { // deletes the WAL: a new chain follows
		t.Fatal(err)
	}

	db = h.open("a")
	defer h.close("a", db)
	c = h.conn(db)
	h.sync("a")
	snaps := h.keys("a", SnapshotLevel)
	last := snaps[len(snaps)-1]
	if len(snaps) != 2 || last.max <= txid+1 || h.state("a").TXID != last.max {
		t.Fatalf("snapshots %+v, state %+v, orphan at %d", snaps, h.state("a"), txid+1)
	}
	h.assertRestoreMatches("a", c)
}

func TestPutLTXRecoversEncoderPanic(t *testing.T) {
	h := newHarness(t, nil)
	r := newWALReplicator("p", nil, h.dbPath("p"), h.svc.o)
	key := LTXKey("p", 0, 2, 2)
	info := LTXInfo{PageSize: 4096, Commit: 1, MinTXID: 2, MaxTXID: 2, Timestamp: time.Now()}
	err := r.putLTX(context.Background(), key, info, func(func(uint32, []byte) error) error { panic("boom") })
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("err = %v", err)
	}
	if _, err := h.store.Get(context.Background(), key); !errors.Is(err, ErrNotExist) {
		t.Fatalf("partial file stored: %v", err)
	}
}

func TestSyncStreamsWALBacklog(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 12800) INSERT INTO t (v) SELECT randomblob(4000) FROM n")
	const backlog = 50 << 20
	if st, err := os.Stat(h.dbPath("a") + "-wal"); err != nil || st.Size() < backlog {
		t.Fatalf("WAL backlog too small: %v, %v", st, err)
	}

	var ms0, ms1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms0)
	h.sync("a")
	runtime.ReadMemStats(&ms1)
	if alloc := ms1.TotalAlloc - ms0.TotalAlloc; alloc > 10<<20 {
		t.Fatalf("sync of a %d MiB backlog allocated %d MiB", backlog>>20, alloc>>20)
	}
	if got := h.keys("a", 0); len(got) != 1 {
		t.Fatalf("level 0 = %+v", got)
	}
	h.assertRestoreMatches("a", c)
}

func TestSyncAfterTransactionShrinksDatabase(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
	shrinkInOneTx(t, c)
	exec(t, c, "INSERT INTO t (v) VALUES (x'01')")
	h.sync("a")
	h.assertRestoreMatches("a", c)
}

func TestOutageLimitAppliesToNonStoreErrors(t *testing.T) {
	setVar(t, &outageWALLimit, 64<<10)
	setVar(t, &outageMinDuration, 50*time.Millisecond)
	h := newHarness(t, nil)
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 && h.state("a").Chain != 0 })
	chain := h.state("a").Chain

	h.store.failEncode.Store(true)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 100; i++ {
		exec(t, c, "INSERT INTO t (v) VALUES (hex(randomblob(2000)))")
	}
	waitFor(t, "encoder failure", func() bool { return strings.Contains(h.lastErr("a"), "injected encoder failure") })
	waitFor(t, "chain break", func() bool { return h.broken("a") })

	h.store.failEncode.Store(false)
	waitFor(t, "new chain", func() bool { return h.state("a").Chain == chain+1 })
	h.sync("a")
	h.assertRestoreMatches("a", c)
}

// listCounter counts List calls.
type listCounter struct {
	Store
	lists atomic.Int32
}

func (s *listCounter) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	s.lists.Add(1)
	return s.Store.List(ctx, prefix)
}

func TestStopWithShutdownDeadline(t *testing.T) {
	t.Run("skips maintenance", func(t *testing.T) {
		var lc *listCounter
		h := newHarness(t, func(o *Options) {
			lc = &listCounter{Store: o.Store}
			o.Store = lc
		})
		db := h.open("a")
		c := h.conn(db)
		exec(t, c, "CREATE TABLE t (v TEXT)")
		h.sync("a")
		c.Close()
		// The chain start lists once, the loop's first maintenance twice
		// (compaction, retention); after it the loop waits an hour.
		waitFor(t, "loop maintenance", func() bool { return lc.lists.Load() >= 3 })
		time.Sleep(50 * time.Millisecond)
		before := lc.lists.Load()
		h.svc.SetDeadline(time.Now().Add(10 * time.Second))
		h.close("a", db)
		if n := lc.lists.Load() - before; n != 0 {
			t.Fatalf("Stop listed the store %d times; maintenance ran at shutdown", n)
		}
		if st := h.state("a"); st.CleanChecksum == nil {
			t.Fatalf("final sync was not clean: %+v", st)
		}
	})

	t.Run("expired", func(t *testing.T) {
		h := newHarness(t, nil)
		db := h.open("a")
		c := h.conn(db)
		exec(t, c, "CREATE TABLE t (v TEXT)")
		h.sync("a")
		c.Close()
		h.svc.SetDeadline(time.Now().Add(-time.Second))
		start := time.Now()
		h.close("a", db)
		if d := time.Since(start); d > time.Second {
			t.Fatalf("Stop past the deadline took %v", d)
		}
		if st, err := h.svc.Status(context.Background(), "a"); err != nil || st.Replicating {
			t.Fatalf("status = %+v, %v", st, err)
		}
		if st := h.state("a"); st.CleanChecksum != nil {
			t.Fatalf("clean stop recorded past the deadline: %+v", st)
		}
	})
}

// TestStaleStateStartsNewChain stores a level-0 file above the saved TXID, as
// when the meta database was restored from an older copy. Neither resume path
// may continue the chain, or it would overwrite that file.
func TestStaleStateStartsNewChain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		clean bool
	}{
		{"clean stop", true},
		{"wal position", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil)
			db := h.open("a")
			c := h.conn(db)
			exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
			exec(t, c, "INSERT INTO t (v) VALUES ('one')")
			h.sync("a")
			if tc.clean {
				c.Close()
				h.close("a", db)
			} else {
				h.svc.abandon("a")
			}
			before := h.state("a")
			if tc.clean != (before.CleanChecksum != nil) {
				t.Fatalf("state %+v", before)
			}
			newer := LTXKey("a", 0, before.TXID+1, before.TXID+1)
			if err := h.store.Put(context.Background(), newer, strings.NewReader("newer")); err != nil {
				t.Fatal(err)
			}

			if tc.clean {
				db = h.open("a")
				c = h.conn(db)
			} else {
				h.svc.Start("a", db)
			}
			defer h.close("a", db)
			exec(t, c, "INSERT INTO t (v) VALUES ('two')")
			h.sync("a")

			rc, err := h.store.Get(context.Background(), newer)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(rc)
			rc.Close()
			if string(b) != "newer" {
				t.Fatal("resumed chain overwrote a newer level-0 file")
			}
			if after := h.state("a"); after.Chain != before.Chain+1 || after.TXID <= before.TXID+1 {
				t.Fatalf("before %+v, after %+v", before, after)
			}
			h.assertRestoreMatches("a", c)
		})
	}
}

type panicStore struct{ Store }

func (panicStore) Put(context.Context, string, io.Reader) error { panic("injected put panic") }

func TestLoopPanicStopsReplicating(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Store = panicStore{o.Store} })
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "replication to stop", func() bool {
		st, err := h.svc.Status(context.Background(), "a")
		return err == nil && !st.Replicating
	})
}

// panicAfterReadStore reads one byte in Put and then panics.
type panicAfterReadStore struct{ Store }

func (panicAfterReadStore) Put(ctx context.Context, key string, r io.Reader) error {
	var b [1]byte
	_, _ = r.Read(b[:])
	panic("injected put panic")
}

func TestPutLTXPanickingStoreDoesNotLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	info := LTXInfo{PageSize: 4096, Commit: 1, MinTXID: 1, MaxTXID: 1, Timestamp: time.Now()}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Put did not panic")
			}
		}()
		_ = putLTX(context.Background(), panicAfterReadStore{}, "a", "k", info, func(yield func(uint32, []byte) error) error {
			return yield(1, make([]byte, 4096))
		})
	}()
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines: %d before, %d after; encoder still blocked", before, runtime.NumGoroutine())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ageWAL sets the WAL's mtime 5s back, so a sync that finds nothing to ship
// trusts its fingerprint.
func (h *harness) ageWAL(id string) {
	h.t.Helper()
	old := time.Now().Add(-5 * time.Second)
	if err := os.Chtimes(h.dbPath(id)+"-wal", old, old); err != nil {
		h.t.Fatal(err)
	}
}

func noBackgroundSync(o *Options) { o.SyncInterval = time.Hour }

func TestIdleSyncSkipsWALReads(t *testing.T) {
	h := newHarness(t, noBackgroundSync)
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	h.sync("a")
	h.ageWAL("a")
	h.sync("a")

	walReads.Store(0)
	for i := 0; i < 3; i++ {
		h.sync("a")
	}
	if n := walReads.Load(); n != 0 {
		t.Fatalf("idle syncs read the WAL %d times", n)
	}

	before := h.state("a")
	l0 := len(h.keys("a", 0))
	exec(t, c, "INSERT INTO t (v) VALUES ('two')")
	h.sync("a")
	if got := len(h.keys("a", 0)); got != l0+1 {
		t.Fatalf("level-0 files = %d, want %d", got, l0+1)
	}
	if after := h.state("a"); after.TXID <= before.TXID {
		t.Fatalf("txid did not advance: before %d, after %d", before.TXID, after.TXID)
	}
	h.assertRestoreMatches("a", c)
}

func TestFreshWALIsNotTrusted(t *testing.T) {
	h := newHarness(t, noBackgroundSync)
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	h.sync("a")
	// A future mtime is never older than the cutoff, however slow the test.
	future := time.Now().Add(time.Hour)
	if err := os.Chtimes(h.dbPath("a")+"-wal", future, future); err != nil {
		t.Fatal(err)
	}
	h.sync("a")

	walReads.Store(0)
	h.sync("a")
	if walReads.Load() == 0 {
		t.Fatal("sync trusted a fingerprint of a freshly written WAL")
	}
}

// TestSameSizeWALRestartIsShipped restarts the WAL after a sealed
// checkpoint with a write shorter than the old WAL, so the file keeps its
// size and only its mtime and contents change.
func TestSameSizeWALRestartIsShipped(t *testing.T) {
	h := newHarness(t, noBackgroundSync)
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 20; i++ {
		exec(t, c, "INSERT INTO t (v) VALUES (hex(randomblob(500)))")
	}
	orig := h.setCheckpointThreshold("a", 1)
	// Runs after the deferred close, when no sync can read the variable.
	t.Cleanup(func() { checkpointThreshold = orig })
	h.sync("a")
	if h.rep("a").checkpoints.Load() == 0 {
		t.Fatal("no checkpoint ran")
	}
	h.setCheckpointThreshold("a", orig)
	h.ageWAL("a")
	h.sync("a")
	walReads.Store(0)
	h.sync("a")
	if n := walReads.Load(); n != 0 {
		t.Fatalf("idle sync read the WAL %d times", n)
	}

	walPath := h.dbPath("a") + "-wal"
	fi, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	before := h.state("a")
	exec(t, c, "UPDATE t SET v = 'x' WHERE id = 1")
	fi2, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if fi2.Size() != fi.Size() {
		t.Fatalf("WAL size changed from %d to %d; the write did not restart the WAL", fi.Size(), fi2.Size())
	}
	h.sync("a")
	if after := h.state("a"); after.Chain != before.Chain || after.TXID != before.TXID+1 {
		t.Fatalf("before %+v, after %+v", before, after)
	}
	h.assertRestoreMatches("a", c)
}

func TestCleanSaveContextOutlivesParent(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	cancel()
	ctx, done := cleanSaveContext(parent)
	defer done()
	if ctx.Err() != nil {
		t.Fatal("clean save context already done")
	}
	dl, ok := ctx.Deadline()
	if !ok || time.Until(dl) > cleanSaveTimeout || time.Until(dl) < cleanSaveTimeout-time.Second {
		t.Fatalf("deadline %v", dl)
	}
}

// The clean-stop save must not use the final sync's context: if that context
// ends after the checkpoint, the clean stop is still recorded.
func TestCleanStopSavedAfterContextEnds(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t VALUES (1, 'a')")
	h.sync("a")
	rep := h.rep("a")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	setVar(t, &beforeCleanSave, func() { cancel() })
	if err := rep.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if ctx.Err() == nil {
		t.Fatal("hook did not run")
	}
	st := h.state("a")
	if !st.Sealed || st.CleanChecksum == nil {
		t.Fatalf("state %+v, want sealed with a clean checksum", st)
	}
	h.close("a", db)
}

// recordPuts replaces id's putState with a recorder of each save's urgency.
func (h *harness) recordPuts(id string) (urgent func() []bool) {
	r := h.rep(id)
	var mu sync.Mutex
	var got []bool
	r.mu.Lock()
	orig := r.putState
	r.putState = func(ctx context.Context, b meta.BackupState, u bool) error {
		mu.Lock()
		got = append(got, u)
		mu.Unlock()
		return orig(ctx, b, u)
	}
	r.mu.Unlock()
	return func() []bool {
		mu.Lock()
		defer mu.Unlock()
		return append([]bool(nil), got...)
	}
}

func TestCloseSavesAreUrgent(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v TEXT)")
	h.sync("a")
	puts := h.recordPuts("a")
	exec(t, c, "INSERT INTO t (v) VALUES ('after sync')")
	h.sync("a")
	exec(t, c, "INSERT INTO t (v) VALUES ('after last sync')")
	before := puts()
	if len(before) == 0 {
		t.Fatal("Sync made no saves")
	}
	for i, u := range before {
		if u {
			t.Fatalf("save %d before Close was urgent", i)
		}
	}
	c.Close()
	h.close("a", db)
	during := puts()[len(before):]
	if len(during) < 2 {
		t.Fatalf("saves during Close = %d, want at least 2", len(during))
	}
	for i, u := range during {
		if !u {
			t.Fatalf("save %d during Close was not urgent", i)
		}
	}
}

func TestOutageUnsealIsUrgent(t *testing.T) {
	setVar(t, &outageWALLimit, 64<<10)
	setVar(t, &outageMinDuration, 0)
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	db := h.open("a")
	defer h.close("a", db)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
	h.sync("a")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 100) INSERT INTO t (v) SELECT randomblob(3000) FROM n")

	puts := h.recordPuts("a")
	r := h.rep("a")
	r.mu.Lock()
	r.st.Sealed = true
	r.failingSince = time.Now().Add(-time.Minute)
	r.mu.Unlock()
	r.checkOutage(context.Background())

	got := puts()
	if len(got) != 1 || !got[0] {
		t.Fatalf("saves = %v, want one urgent save", got)
	}
	if !h.broken("a") {
		t.Fatal("chain was not broken")
	}
}

// A routine save queued behind a routine backlog when Stop starts is
// promoted to the urgent lane, so the runner's sync ends and the final sync
// runs before the stop deadline.
func TestStopPromotesQueuedSave(t *testing.T) {
	const n = 300
	blocked, release := make(chan struct{}), make(chan struct{})
	var blockOnce, releaseOnce sync.Once
	stopped := make(chan struct{})
	var seenA atomic.Bool
	last := fmt.Sprintf("r%03d", n-1)
	t.Cleanup(meta.SetPutStateHookForTesting(func(b meta.BackupState) error {
		switch b.DatabaseID {
		case "block":
			blockOnce.Do(func() { close(blocked) })
			<-release
		case "a":
			seenA.Store(true)
		case last:
			// The batch after the first holds up the writer until the
			// stop has returned, unless a's save was written before it.
			if !seenA.Load() {
				select {
				case <-stopped:
				case <-time.After(finalSyncTimeout + 2*time.Second):
				}
			}
		}
		return nil
	}))
	h := newHarness(t, nil)
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	ctx := context.Background()
	errs := make(chan error, n+1)
	go func() { errs <- h.meta.PutBackupState(ctx, meta.BackupState{DatabaseID: "block"}) }()
	<-blocked
	for i := 0; i < n; i++ {
		go func() { errs <- h.meta.PutBackupState(ctx, meta.BackupState{DatabaseID: fmt.Sprintf("r%03d", i)}) }()
	}
	waitFor(t, "routine backlog", func() bool { return h.meta.QueuedBackupStates() == n })
	db := h.open("a")
	waitFor(t, "chain-start save", func() bool { return h.meta.QueuedBackupStates() == n+1 })
	rep := h.rep("a")

	start := time.Now()
	go func() {
		h.svc.Stop("a")
		close(stopped)
	}()
	select {
	case <-rep.stopping:
	case <-time.After(time.Second):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case <-stopped:
	case <-time.After(2 * finalSyncTimeout):
		t.Fatal("Stop did not return")
	}
	if d := time.Since(start); d >= finalSyncTimeout {
		t.Fatalf("Stop took %v", d)
	}
	if st := h.state("a"); st.CleanChecksum == nil {
		t.Fatalf("no clean stop recorded: %+v", st)
	}
	for i := 0; i < n+1; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicatorShrinksWALOverCap(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	db := h.openWith("a", engine.OpenOptions{ManualCheckpoint: true, MaxPageCount: 256, MaxWALFactor: 4, MinWALCapBytes: 1 << 20})
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t(b)")
	exec(t, c, "INSERT INTO t VALUES (1)")
	h.sync("a")
	chain := h.state("a").Chain

	full := false
	for i := 0; i < 200 && !full; i++ {
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "UPDATE t SET b = randomblob(200000)"}, nil)
		var ee *engine.Error
		full = errors.As(err, &ee) && ee.Code == "SQLITE_FULL"
		if err != nil && !full {
			t.Fatal(err)
		}
	}
	if !full {
		t.Skip("WAL did not reach the cap")
	}
	walPath := h.dbPath("a") + "-wal"
	before, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}

	h.sync("a")

	after, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("WAL size %d after sync, was %d", after.Size(), before.Size())
	}
	exec(t, c, "UPDATE t SET b = randomblob(200000)")
	h.sync("a")
	if got := h.state("a").Chain; got != chain {
		t.Errorf("chain = %d, want %d: shrinking the WAL must not break the chain", got, chain)
	}
}

func TestShrinkWALLosesNothingWhenWrittenAfterBarrier(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	db := h.openWith("a", engine.OpenOptions{ManualCheckpoint: true, MaxPageCount: 256, MaxWALFactor: 4, MinWALCapBytes: 1 << 20})
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t(b)")
	exec(t, c, "CREATE TABLE t2(v)")
	exec(t, c, "INSERT INTO t VALUES (1)")
	h.sync("a")

	full := false
	for i := 0; i < 200 && !full; i++ {
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "UPDATE t SET b = randomblob(200000)"}, nil)
		var ee *engine.Error
		full = errors.As(err, &ee) && ee.Code == "SQLITE_FULL"
		if err != nil && !full {
			t.Fatal(err)
		}
	}
	if !full {
		t.Skip("WAL did not reach the cap")
	}

	// After the barrier is released another connection commits, and a
	// reader that starts after that commit makes the TRUNCATE busy. The
	// busy checkpoint backfills the commit, which was never shipped.
	var reader engine.Conn
	hooked := false
	setVar(t, &beforeShrinkTruncate, func() {
		if hooked {
			return
		}
		hooked = true
		w := h.conn(db)
		w.(engine.WALCapConn).ExemptFromWALCap()
		exec(t, w, "INSERT INTO t2 VALUES (42)")
		reader = h.conn(db)
		exec(t, reader, "BEGIN")
		if _, err := reader.Execute(context.Background(), engine.Stmt{SQL: "SELECT count(*) FROM t2", WantRows: true}, &intSink{}); err != nil {
			t.Error(err)
		}
	})
	if err := h.rep("a").Sync(context.Background()); err == nil {
		t.Fatal("sync succeeded although the database was written during the shrink")
	}
	if !hooked {
		t.Fatal("hook did not run")
	}
	exec(t, reader, "COMMIT")
	// A write restarts the WAL over the backfilled frames.
	w := h.conn(db)
	w.(engine.WALCapConn).ExemptFromWALCap()
	exec(t, w, "INSERT INTO t2 VALUES (43)")
	h.sync("a")
	h.sync("a")
	h.assertRestoreMatches("a", c)
}

func TestReplicatorShrinksWALOfReopenedDatabase(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.SyncInterval = time.Hour })
	opts := engine.OpenOptions{ManualCheckpoint: true, MaxPageCount: 256, MaxWALFactor: 4, MinWALCapBytes: 1 << 20}
	db := h.openWith("a", opts)
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t(b)")
	exec(t, c, "INSERT INTO t VALUES (1)")
	h.sync("a")
	full := false
	for i := 0; i < 200 && !full; i++ {
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "UPDATE t SET b = randomblob(200000)"}, nil)
		var ee *engine.Error
		full = errors.As(err, &ee) && ee.Code == "SQLITE_FULL"
		if err != nil && !full {
			t.Fatal(err)
		}
	}
	if !full {
		t.Skip("WAL did not reach the cap")
	}
	// Copying the files of the open database gives the image a crash leaves.
	if err := os.MkdirAll(filepath.Dir(h.dbPath("b")), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, sfx := range []string{"", "-wal"} {
		data, err := os.ReadFile(h.dbPath("a") + sfx)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(h.dbPath("b")+sfx, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	db2 := h.openWith("b", opts)
	defer h.close("b", db2)
	walPath := h.dbPath("b") + "-wal"
	before, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	h.sync("b")
	h.sync("b")
	after, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("WAL size %d after sync, was %d", after.Size(), before.Size())
	}
	exec(t, h.conn(db2), "UPDATE t SET b = randomblob(200000)")
}
