package backup

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	mathrand "math/rand/v2"
	"os"
	osexec "os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// restoreHarness opens database id, runs setup on a connection, waits for the
// first snapshot and syncs, then stops replication and closes the database.
func (h *harness) backedUp(id string, setup func(c engine.Conn)) {
	h.t.Helper()
	db := h.open(id)
	waitFor(h.t, "first snapshot", func() bool { return len(h.keys(id, SnapshotLevel)) == 1 })
	setup(h.conn(db))
	h.sync(id)
	h.close(id, db)
}

func (h *harness) restore(id string, at *time.Time) RestoreResult {
	h.t.Helper()
	res, err := h.svc.Restore(context.Background(), id, at)
	if err != nil {
		h.t.Fatalf("restore: %v", err)
	}
	return res
}

func (h *harness) localConn(id string) engine.Conn {
	h.t.Helper()
	return openRestored(h.t, h.eng, h.dbPath(id))
}

func TestRestoreLatest(t *testing.T) {
	h := newHarness(t, nil)
	h.backedUp("a", func(c engine.Conn) {
		exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
		exec(t, c, "INSERT INTO t (v) VALUES ('one'), ('two')")
	})
	want := dump(t, h.localConn("a"))

	if err := os.WriteFile(h.dbPath("a"), []byte("garbage, not a database"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := h.state("a")
	res := h.restore("a", nil)
	if res.TXID == 0 || res.Timestamp.IsZero() {
		t.Fatalf("result = %+v", res)
	}
	if got := dump(t, h.localConn("a")); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored rows differ: %v vs %v", got, want)
	}
	after := h.state("a")
	if after.Chain != before.Chain+1 || after.WALOffset != 0 || after.CleanChecksum == nil || after.TXID <= before.TXID {
		t.Fatalf("state before %+v, after %+v", before, after)
	}
	if snaps := h.keys("a", SnapshotLevel); snaps[len(snaps)-1].max != after.TXID {
		t.Fatalf("snapshots %+v, state txid %d", snaps, after.TXID)
	}
	matches, _ := filepath.Glob(filepath.Join(filepath.Dir(h.dbPath("a")), "restore-*"))
	if len(matches) != 0 {
		t.Fatalf("staging files left: %v", matches)
	}
}

func TestRestorePointInTime(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v TEXT)")
	exec(t, c, "INSERT INTO t VALUES ('A')")
	h.sync("a")
	t1 := time.Now()
	time.Sleep(20 * time.Millisecond)
	exec(t, c, "INSERT INTO t VALUES ('B')")
	h.sync("a")
	h.close("a", db)
	t2 := time.Now()
	time.Sleep(20 * time.Millisecond)

	res := h.restore("a", &t1)
	if res.Timestamp.After(t1) {
		t.Fatalf("timestamp %v after %v", res.Timestamp, t1)
	}
	got := dump(t, h.localConn("a"))["t"]
	if len(got) != 1 || got[0][0].Text != "A" {
		t.Fatalf("rows at t1 = %v", got)
	}

	// The state before the restore stays reachable by time.
	h.restore("a", &t2)
	if got := dump(t, h.localConn("a"))["t"]; len(got) != 2 {
		t.Fatalf("rows at t2 = %v", got)
	}
}

func TestRestoreBeforeFirstSnapshot(t *testing.T) {
	h := newHarness(t, nil)
	before := time.Now().Add(-time.Hour)
	h.backedUp("a", func(c engine.Conn) { exec(t, c, "CREATE TABLE t (v)") })
	_, err := h.svc.Restore(context.Background(), "a", &before)
	if !errors.Is(err, ErrNoBackupAtTime) {
		t.Fatalf("err = %v", err)
	}
}

func TestRestoreNoBackup(t *testing.T) {
	h := newHarness(t, nil)
	_, err := h.svc.Restore(context.Background(), "nope", nil)
	if !errors.Is(err, ErrNoBackup) {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(h.dataDir, "dbs", "nope", "data.db")); err == nil {
		t.Fatal("data.db created")
	}
}

func TestRestoreMissingLocalFiles(t *testing.T) {
	h := newHarness(t, nil)
	h.backedUp("a", func(c engine.Conn) {
		exec(t, c, "CREATE TABLE t (v TEXT)")
		exec(t, c, "INSERT INTO t VALUES ('x')")
	})
	want := dump(t, h.localConn("a"))
	if err := os.RemoveAll(filepath.Join(h.dataDir, "dbs", "a")); err != nil {
		t.Fatal(err)
	}
	h.restore("a", nil)
	if got := dump(t, h.localConn("a")); !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}

	if err := os.Remove(h.dbPath("a")); err != nil {
		t.Fatal(err)
	}
	h.restore("a", nil)
	if got := dump(t, h.localConn("a")); !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func TestRestoreAfterVacuum(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 2000) INSERT INTO t (v) SELECT hex(randomblob(200)) FROM n")
	h.sync("a")
	big := queryInt(t, c, "PRAGMA page_count")
	exec(t, c, "DELETE FROM t WHERE id > 20")
	exec(t, c, "VACUUM")
	small := queryInt(t, c, "PRAGMA page_count")
	if small >= big {
		t.Fatalf("vacuum did not shrink: %d -> %d", big, small)
	}
	h.sync("a")
	h.close("a", db)

	want := dump(t, h.localConn("a"))
	h.restore("a", nil)
	lc := h.localConn("a")
	if got := dump(t, lc); !reflect.DeepEqual(got, want) {
		t.Fatal("restored rows differ from local")
	}
	if got := queryInt(t, lc, "PRAGMA page_count"); got != small {
		t.Fatalf("page_count = %d, want %d", got, small)
	}
}

func TestPlanSkipsGapsAndPrefersLevel1(t *testing.T) {
	st := cpStore(t)
	t0 := time.UnixMilli(1_700_000_000_000)
	ts := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	cpPut(t, st, SnapshotLevel, 1, 1, ts(0), 1, map[uint32]byte{1: 1})
	cpPut(t, st, 0, 2, 2, ts(1), 1, map[uint32]byte{1: 2})
	cpPut(t, st, 0, 3, 3, ts(2), 1, map[uint32]byte{1: 3})
	cpPut(t, st, 1, 2, 3, ts(2), 1, map[uint32]byte{1: 3})
	cpPut(t, st, 0, 4, 4, ts(3), 1, map[uint32]byte{1: 4})
	cpPut(t, st, 0, 5, 5, ts(4), 1, map[uint32]byte{1: 5})
	// Gap at 6: this file must never be used.
	cpPut(t, st, 0, 7, 7, ts(6), 1, map[uint32]byte{1: 7})

	keys := func(at *time.Time) []string {
		steps, err := planRestore(context.Background(), st, "db", at)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, s := range steps {
			out = append(out, s.key[len("dbs/db/ltx/"):])
		}
		return out
	}
	all := keys(nil)
	if len(all) != 4 || !strings.HasPrefix(all[1], "1/") || !strings.HasPrefix(all[3], "0/") {
		t.Fatalf("plan = %v", all)
	}
	at := ts(2).Add(500 * time.Millisecond)
	if got := keys(&at); len(got) != 2 || !strings.HasPrefix(got[1], "1/") {
		t.Fatalf("plan at %v = %v", at, got)
	}
	at = ts(1).Add(500 * time.Millisecond)
	if got := keys(&at); len(got) != 2 || !strings.HasPrefix(got[1], "0/") {
		t.Fatalf("plan at %v = %v", at, got)
	}
}

func TestLitestreamRestoresOurBackup(t *testing.T) {
	bin := os.Getenv("LITESTREAM_BIN")
	if bin == "" {
		t.Skip("LITESTREAM_BIN not set")
	}
	h := newHarness(t, nil)
	h.backedUp("a", func(c engine.Conn) {
		exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
		exec(t, c, "INSERT INTO t (v) VALUES ('one'), ('two'), ('three')")
	})
	want := dump(t, h.localConn("a"))

	out := filepath.Join(t.TempDir(), "out.db")
	url := "file://" + filepath.Join(filepath.Dir(h.dataDir), "bucket", "dbs", "a")
	cmd := osexec.Command(bin, "restore", "-o", out, url)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("litestream restore %s: %v\n%s", url, err, b)
	}
	if got := dump(t, openRestored(t, h.eng, out)); !reflect.DeepEqual(got, want) {
		t.Fatalf("litestream restored %v, want %v", got, want)
	}
}

func TestPlanChainBoundaries(t *testing.T) {
	st := cpStore(t)
	t0 := time.UnixMilli(1_700_000_000_000)
	ts := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	p := map[uint32]byte{1: 1}
	cpPut(t, st, SnapshotLevel, 1, 1, ts(0), 1, p)
	for i := uint64(2); i <= 5; i++ {
		cpPut(t, st, 0, i, i, ts(int(i)-1), 1, p)
	}
	cpPut(t, st, 0, 6, 6, ts(5), 1, p) // orphan
	cpPut(t, st, SnapshotLevel, 1, 7, ts(6), 1, p)
	cpPut(t, st, 0, 8, 8, ts(7), 1, p)
	cpPut(t, st, 0, 9, 9, ts(8), 1, p)

	plan := func(at *time.Time) []string {
		steps, err := planRestore(context.Background(), st, "db", at)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, s := range steps {
			out = append(out, s.key[len("dbs/db/ltx/"):])
		}
		return out
	}
	want := func(snapMax uint64, l0 ...uint64) []string {
		out := []string{LTXKey("db", SnapshotLevel, 1, snapMax)[len("dbs/db/ltx/"):]}
		for _, n := range l0 {
			out = append(out, LTXKey("db", 0, n, n)[len("dbs/db/ltx/"):])
		}
		return out
	}
	check := func(name string, at *time.Time, w []string) {
		t.Helper()
		if got := plan(at); !reflect.DeepEqual(got, w) {
			t.Fatalf("%s: plan = %v, want %v", name, got, w)
		}
	}
	at := ts(3)
	check("t3", &at, want(1, 2, 3, 4))
	at = ts(5)
	check("t5", &at, want(1, 2, 3, 4, 5, 6))
	at = ts(5).Add(500 * time.Millisecond)
	check("between t5 and t6", &at, want(1, 2, 3, 4, 5, 6))
	check("latest", nil, want(7, 8, 9))
}

// restoredCopy restores id's backup as of at into a fresh data directory and
// returns its rows.
func (h *harness) restoredCopy(id string, at *time.Time) map[string][][]engine.Value {
	h.t.Helper()
	dir := h.t.TempDir()
	if _, err := RestoreDB(context.Background(), h.store, h.eng, dir, id, at); err != nil {
		h.t.Fatalf("restore copy: %v", err)
	}
	return dump(h.t, openRestored(h.t, h.eng, filepath.Join(dir, "dbs", id, "data.db")))
}

func TestRestoreIsLatestBackupBeforeNextOpen(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v TEXT)")
	exec(t, c, "INSERT INTO t VALUES ('A')")
	h.sync("a")
	t1 := time.Now()
	time.Sleep(20 * time.Millisecond)
	exec(t, c, "INSERT INTO t VALUES ('B')")
	h.sync("a")
	c.Close()
	h.close("a", db)

	h.restore("a", &t1)
	want := dump(t, h.localConn("a"))
	if got := want["t"]; len(got) != 1 || got[0][0].Text != "A" {
		t.Fatalf("rows at t1 = %v", got)
	}

	// No open in between: the bucket's latest state is the restored one.
	if got := h.restoredCopy("a", nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("latest backup after restore = %v, want %v", got, want)
	}
	now := time.Now()
	if got := h.restoredCopy("a", &now); !reflect.DeepEqual(got, want) {
		t.Fatalf("backup as of now after restore = %v, want %v", got, want)
	}
	h.restore("a", nil)
	if got := dump(t, h.localConn("a")); !reflect.DeepEqual(got, want) {
		t.Fatalf("restore to latest after restore = %v, want %v", got, want)
	}

	// The next open resumes the restored chain without another snapshot.
	snaps := len(h.keys("a", SnapshotLevel))
	db = h.open("a")
	defer h.close("a", db)
	c = h.conn(db)
	exec(t, c, "INSERT INTO t VALUES ('C')")
	h.sync("a")
	if got := len(h.keys("a", SnapshotLevel)); got != snaps {
		t.Fatalf("snapshots %d -> %d after reopening", snaps, got)
	}
	h.assertRestoreMatches("a", c)
}

func TestRestoreSnapshotAfterLastSync(t *testing.T) {
	ctx := context.Background()
	var now time.Time
	h := newHarness(t, func(o *Options) { o.Now = func() time.Time { return now } })
	now = time.Now()
	h.backedUp("a", func(c engine.Conn) {
		exec(t, c, "CREATE TABLE t (v TEXT)")
		exec(t, c, "INSERT INTO t VALUES ('A')")
	})
	oldSnaps := h.keys("a", SnapshotLevel)

	last := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	st := h.state("a")
	st.LastSyncAt = &last
	if err := h.meta.PutBackupState(ctx, st); err != nil {
		t.Fatal(err)
	}
	now = last.Add(-time.Minute)
	h.restore("a", nil)

	snaps := h.keys("a", SnapshotLevel)
	if len(snaps) != len(oldSnaps)+1 {
		t.Fatalf("snapshots %v -> %v", oldSnaps, snaps)
	}
	newKey := LTXKey("a", SnapshotLevel, 1, snaps[len(snaps)-1].max)
	info, err := readInfo(ctx, h.store, newKey)
	if err != nil {
		t.Fatal(err)
	}
	if want := last.Add(time.Millisecond); !info.Timestamp.Equal(want) {
		t.Fatalf("snapshot timestamp = %v, want %v", info.Timestamp, want)
	}
	steps, err := planRestore(ctx, h.store, "a", &last)
	if err != nil {
		t.Fatal(err)
	}
	if steps[0].key == newKey {
		t.Fatalf("restore as of %v chose the new snapshot", last)
	}
}

func TestRestoreSwapFailureRemovesSnapshot(t *testing.T) {
	h := newHarness(t, nil)
	h.backedUp("a", func(c engine.Conn) {
		exec(t, c, "CREATE TABLE t (v TEXT)")
	})
	before := h.keys("a", SnapshotLevel)
	// A directory at data.db makes the rename of the staging file fail.
	if err := os.Remove(h.dbPath("a")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(h.dbPath("a"), "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Restore(context.Background(), "a", nil); err == nil {
		t.Fatal("restore succeeded although the swap failed")
	}
	if got := h.keys("a", SnapshotLevel); !reflect.DeepEqual(got, before) {
		t.Fatalf("snapshots after failed swap = %v, want %v", got, before)
	}
}

func TestRestoreStateSaveFailureStillSucceeds(t *testing.T) {
	h := newHarness(t, nil)
	h.backedUp("a", func(c engine.Conn) {
		exec(t, c, "CREATE TABLE t (v TEXT)")
		exec(t, c, "INSERT INTO t VALUES ('A')")
	})
	want := dump(t, h.localConn("a"))
	oldState := h.state("a")
	snaps := len(h.keys("a", SnapshotLevel))

	var calls int
	setVar(t, &putRestoredState, func(ctx context.Context, ms *meta.Store, st meta.BackupState) error {
		calls++
		return errors.New("injected state failure")
	})
	exec(t, h.localConn("a"), "DELETE FROM t")
	res, err := h.svc.Restore(context.Background(), "a", nil)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if res.TXID == 0 || calls != 3 {
		t.Fatalf("result %+v, state save attempts %d", res, calls)
	}
	if got := dump(t, h.localConn("a")); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored = %v, want %v", got, want)
	}
	if got := h.state("a"); got.Chain != oldState.Chain || got.TXID != oldState.TXID {
		t.Fatalf("state changed: %+v -> %+v", oldState, got)
	}

	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "new chain", func() bool { return h.state("a").Chain > oldState.Chain })
	waitFor(t, "new snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) > snaps+1 })
	h.sync("a")
	h.assertRestoreMatches("a", h.conn(db))
}

// partCountStore counts the range reads longer than an LTX header and the
// most of them open at once. Each is delayed so concurrent reads overlap.
type partCountStore struct {
	Store
	parts, open, maxOpen atomic.Int64
}

func (s *partCountStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if n <= ltx.HeaderSize {
		return s.Store.GetRange(ctx, key, off, n)
	}
	s.parts.Add(1)
	cur := s.open.Add(1)
	for {
		m := s.maxOpen.Load()
		if cur <= m || s.maxOpen.CompareAndSwap(m, cur) {
			break
		}
	}
	time.Sleep(20 * time.Millisecond)
	rc, err := s.Store.GetRange(ctx, key, off, n)
	if err != nil {
		s.open.Add(-1)
		return nil, err
	}
	return &partReader{ReadCloser: rc, done: func() { s.open.Add(-1) }}, nil
}

type partReader struct {
	io.ReadCloser
	once sync.Once
	done func()
}

func (r *partReader) Close() error {
	r.once.Do(r.done)
	return r.ReadCloser.Close()
}

// backUpLargeDB writes a database of about 40 MiB of pseudo-random blobs and
// stores it as the snapshot of id at TXID 1. It returns the database path.
func backUpLargeDB(t *testing.T, eng engine.Engine, st Store, id string) string {
	t.Helper()
	ctx := context.Background()
	src := filepath.Join(t.TempDir(), "src.db")
	db, err := eng.Open(src, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
	exec(t, c, "BEGIN")
	rng := mathrand.New(mathrand.NewPCG(1, 2))
	blob := make([]byte, 64<<10)
	for i := 0; i < 640; i++ {
		for j := 0; j < len(blob); j += 8 {
			binary.LittleEndian.PutUint64(blob[j:], rng.Uint64())
		}
		if _, err := c.Execute(ctx, engine.Stmt{SQL: "INSERT INTO t (v) VALUES (?)", Args: []engine.Value{{Kind: engine.KindBlob, Blob: blob}}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	exec(t, c, "COMMIT")
	c.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	pageSize, commit, err := snapshotDims(src, src+"-wal", WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	if size := int64(pageSize) * int64(commit); size < 40<<20 {
		t.Fatalf("source database is %d bytes", size)
	}
	info := LTXInfo{PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: 1, Timestamp: time.Now()}
	err = putLTX(ctx, st, id, LTXKey(id, SnapshotLevel, 1, 1), info, false, func(yield func(uint32, []byte) error) error {
		_, _, err := ReadSnapshot(src, src+"-wal", WALPos{}, yield)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func noRestoreLeftovers(t *testing.T, dir string) {
	t.Helper()
	matches, _ := filepath.Glob(filepath.Join(dir, "restore-*"))
	if len(matches) != 0 {
		t.Fatalf("staging files left: %v", matches)
	}
}

func TestRestoreDBWithParallelParts(t *testing.T) {
	eng := enginetest.Engine(t)
	st := &partCountStore{Store: cpStore(t)}
	src := backUpLargeDB(t, eng, st, "a")

	dataDir := t.TempDir()
	res, err := RestoreDBWith(context.Background(), st, eng, dataDir, "a", nil, RestoreOptions{Concurrency: 4, SkipIntegrityCheck: true})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dataDir, "dbs", "a", "data.db")
	want, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("restored file differs from the source (%d vs %d bytes)", len(got), len(want))
	}
	if n := queryInt(t, openRestored(t, eng, path), "SELECT count(*) FROM t"); n != 640 {
		t.Fatalf("rows = %d", n)
	}
	sum, err := fileCRC64(path)
	if err != nil {
		t.Fatal(err)
	}
	if res.TXID != 1 || res.PostApplyChecksum != sum {
		t.Fatalf("result %+v, file checksum %d", res, sum)
	}
	if p, m := st.parts.Load(), st.maxOpen.Load(); p < 5 || m < 2 || m > 4 {
		t.Fatalf("%d part reads, at most %d open at once", p, m)
	}
	noRestoreLeftovers(t, filepath.Dir(path))
}

func TestRestoreDBWithCorruptSnapshot(t *testing.T) {
	eng := enginetest.Engine(t)
	bucket := filepath.Join(t.TempDir(), "bucket")
	st, err := OpenStore(context.Background(), "file://"+bucket+"?create_dir=true", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	backUpLargeDB(t, eng, st, "a")

	obj := filepath.Join(bucket, filepath.FromSlash(LTXKey("a", SnapshotLevel, 1, 1)))
	b, err := os.ReadFile(obj)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 0xff
	if err := os.WriteFile(obj, b, 0o600); err != nil {
		t.Fatal(err)
	}

	dataDir := t.TempDir()
	_, err = RestoreDBWith(context.Background(), st, eng, dataDir, "a", nil, RestoreOptions{Concurrency: 4, SkipIntegrityCheck: true})
	if !errors.Is(err, ltx.ErrChecksumMismatch) {
		t.Fatalf("err = %v", err)
	}
	dir := filepath.Join(dataDir, "dbs", "a")
	if _, err := os.Stat(filepath.Join(dir, "data.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("data.db: %v", err)
	}
	noRestoreLeftovers(t, dir)
}

// putTrackedLTX stores a level-0 file at txid with checksum tracking whose
// page 1 holds fill and whose trailer records post.
func putTrackedLTX(t *testing.T, st Store, txid uint64, fill byte, post ltx.Checksum) {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	err = enc.EncodeHeader(ltx.Header{
		Version: ltx.Version, PageSize: cpPageSize, Commit: 1,
		MinTXID: ltx.TXID(txid), MaxTXID: ltx.TXID(txid), Timestamp: time.Now().UnixMilli(),
		PreApplyChecksum: ltx.ChecksumFlag | 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, bytes.Repeat([]byte{fill}, cpPageSize)); err != nil {
		t.Fatal(err)
	}
	enc.SetPostApplyChecksum(post)
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(context.Background(), LTXKey("db", 0, txid, txid), &buf); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreDBWithChecksPostApplyChecksum(t *testing.T) {
	right := ltx.ChecksumPage(1, bytes.Repeat([]byte{7}, cpPageSize))
	for _, tc := range []struct {
		name string
		post ltx.Checksum
		ok   bool
	}{
		{"matching", right, true},
		{"mismatching", right ^ 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := cpStore(t)
			cpPut(t, st, SnapshotLevel, 1, 1, time.Now(), 1, map[uint32]byte{1: 1})
			putTrackedLTX(t, st, 2, 7, tc.post)
			dataDir := t.TempDir()
			res, err := RestoreDBWith(context.Background(), st, nil, dataDir, "db", nil, RestoreOptions{SkipIntegrityCheck: true})
			dir := filepath.Join(dataDir, "dbs", "db")
			if tc.ok {
				if err != nil || res.TXID != 2 {
					t.Fatalf("res %+v, err %v", res, err)
				}
				return
			}
			if !errors.Is(err, ltx.ErrChecksumMismatch) {
				t.Fatalf("err = %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "data.db")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("data.db: %v", err)
			}
			noRestoreLeftovers(t, dir)
		})
	}
}

// failPartStore fails the range read of the second part; the other part
// reads wait for their context to end and count the cancellations.
type failPartStore struct {
	Store
	cancelled atomic.Int64
}

var errPartRead = errors.New("part read failed")

func (s *failPartStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if n <= ltx.HeaderSize {
		return s.Store.GetRange(ctx, key, off, n)
	}
	if off == restorePartSize {
		return nil, errPartRead
	}
	select {
	case <-ctx.Done():
		s.cancelled.Add(1)
		return nil, ctx.Err()
	case <-time.After(10 * time.Second):
		return nil, errors.New("part read not cancelled")
	}
}

func TestRestoreDBWithPartErrorCancelsOthers(t *testing.T) {
	eng := enginetest.Engine(t)
	base := cpStore(t)
	backUpLargeDB(t, eng, base, "a")
	st := &failPartStore{Store: base}

	dataDir := t.TempDir()
	_, err := RestoreDBWith(context.Background(), st, eng, dataDir, "a", nil, RestoreOptions{Concurrency: 4, SkipIntegrityCheck: true})
	if !errors.Is(err, errPartRead) {
		t.Fatalf("err = %v", err)
	}
	if st.cancelled.Load() == 0 {
		t.Fatal("no part read was cancelled")
	}
	dir := filepath.Join(dataDir, "dbs", "a")
	if _, err := os.Stat(filepath.Join(dir, "data.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("data.db: %v", err)
	}
	noRestoreLeftovers(t, dir)
}

func TestRestoreDBWithReportsPhases(t *testing.T) {
	eng := enginetest.Engine(t)
	st := cpStore(t)
	backUpLargeDB(t, eng, st, "a")

	var phases []string
	_, err := RestoreDBWith(context.Background(), st, eng, t.TempDir(), "a", nil, RestoreOptions{
		SkipIntegrityCheck: true,
		OnPhase: func(phase string, d time.Duration) {
			if d < 0 {
				t.Errorf("phase %s took %s", phase, d)
			}
			phases = append(phases, phase)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"download", "verify", "swap"}; !reflect.DeepEqual(phases, want) {
		t.Fatalf("phases = %v, want %v", phases, want)
	}
}

func TestPutSnapshotFileRoundTrips(t *testing.T) {
	eng := enginetest.Engine(t)
	src := filepath.Join(t.TempDir(), "src.db")
	db, err := eng.Open(src, engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('x'), ('y')")
	c.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st := cpStore(t)
	if err := PutSnapshotFile(context.Background(), st, "bench", src); err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	if _, err := RestoreDB(context.Background(), st, eng, dataDir, "bench", nil); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dataDir, "dbs", "bench", "data.db")
	if n := queryInt(t, openRestored(t, eng, path), "SELECT count(*) FROM t"); n != 2 {
		t.Fatalf("rows = %d", n)
	}
}
