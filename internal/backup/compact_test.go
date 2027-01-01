package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

const cpPageSize = 512

func cpStore(t *testing.T) Store {
	t.Helper()
	st, err := OpenStore(context.Background(), "file://"+filepath.Join(t.TempDir(), "bucket")+"?create_dir=true", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// cpPut stores an LTX file whose pages hold the byte fill[pgno].
func cpPut(t *testing.T, s Store, level int, min, max uint64, ts time.Time, commit uint32, pages map[uint32]byte) {
	t.Helper()
	var buf bytes.Buffer
	err := EncodeLTX(&buf, LTXInfo{PageSize: cpPageSize, Commit: commit, MinTXID: min, MaxTXID: max, Timestamp: ts},
		func(yield func(uint32, []byte) error) error {
			for pg := uint32(1); pg <= commit; pg++ {
				b, ok := pages[pg]
				if !ok {
					continue
				}
				if err := yield(pg, bytes.Repeat([]byte{b}, cpPageSize)); err != nil {
					return err
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), LTXKey("db", level, min, max), &buf); err != nil {
		t.Fatal(err)
	}
}

func cpKeys(t *testing.T, s Store) []string {
	t.Helper()
	files, err := listLTX(context.Background(), s, "db")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range files {
		out = append(out, f.key[len("dbs/db/ltx/"):])
	}
	return out
}

func cpRestore(t *testing.T, s Store, keys ...string) []byte {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, k := range keys {
		rc, err := s.Get(context.Background(), "dbs/db/ltx/"+k)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ApplyLTX(f, rc); err != nil {
			t.Fatal(err)
		}
		rc.Close()
	}
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func eqStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestCompactHour(t *testing.T) {
	ctx := context.Background()
	s := cpStore(t)
	now := time.Date(2026, 1, 10, 12, 30, 0, 0, time.UTC)
	cpPut(t, s, SnapshotLevel, 1, 1, now.Add(-3*time.Hour), 3, map[uint32]byte{1: 1, 2: 1, 3: 1})
	// hour 09: txids 2-4, hour 10: 5-6, hour 12 (current): 7-8.
	cpPut(t, s, 0, 2, 2, time.Date(2026, 1, 10, 9, 5, 0, 0, time.UTC), 3, map[uint32]byte{2: 2})
	cpPut(t, s, 0, 3, 3, time.Date(2026, 1, 10, 9, 50, 0, 0, time.UTC), 4, map[uint32]byte{4: 3, 1: 3})
	cpPut(t, s, 0, 4, 4, time.Date(2026, 1, 10, 9, 59, 0, 0, time.UTC), 4, map[uint32]byte{2: 4})
	cpPut(t, s, 0, 5, 5, time.Date(2026, 1, 10, 10, 1, 0, 0, time.UTC), 5, map[uint32]byte{5: 5})
	cpPut(t, s, 0, 6, 6, time.Date(2026, 1, 10, 10, 2, 0, 0, time.UTC), 5, map[uint32]byte{3: 6})
	cpPut(t, s, 0, 7, 7, time.Date(2026, 1, 10, 12, 10, 0, 0, time.UTC), 5, map[uint32]byte{1: 7})
	cpPut(t, s, 0, 8, 8, time.Date(2026, 1, 10, 12, 20, 0, 0, time.UTC), 5, map[uint32]byte{4: 8})

	var l0 []string
	for _, k := range cpKeys(t, s) {
		if k[0] == '0' {
			l0 = append(l0, k)
		}
	}
	snap := "9/" + "0000000000000001-0000000000000001.ltx"
	want := cpRestore(t, s, append([]string{snap}, l0...)...)

	for i := 0; i < 2; i++ { // second run is a no-op
		if err := compactHour(ctx, s, "db", now); err != nil {
			t.Fatal(err)
		}
	}
	var l1 []string
	for _, k := range cpKeys(t, s) {
		if k[0] == '1' {
			l1 = append(l1, k)
		}
	}
	wantL1 := []string{"1/0000000000000002-0000000000000004.ltx", "1/0000000000000005-0000000000000006.ltx"}
	if !eqStrings(l1, wantL1) {
		t.Fatalf("level 1 = %v, want %v", l1, wantL1)
	}
	got := cpRestore(t, s, snap, wantL1[0], wantL1[1], "0/0000000000000007-0000000000000007.ltx", "0/0000000000000008-0000000000000008.ltx")
	if !bytes.Equal(got, want) {
		t.Fatal("restore through level 1 differs from restore through level 0")
	}
	info, err := readInfo(ctx, s, "dbs/db/ltx/"+wantL1[0])
	if err != nil {
		t.Fatal(err)
	}
	if !info.Timestamp.Equal(time.Date(2026, 1, 10, 9, 59, 0, 0, time.UTC)) {
		t.Fatalf("timestamp = %v, want newest source's", info.Timestamp)
	}
}

func TestCompactHourDoesNotSpanChainStart(t *testing.T) {
	ctx := context.Background()
	s := cpStore(t)
	now := time.Date(2026, 1, 10, 12, 30, 0, 0, time.UTC)
	h := func(m int) time.Time { return time.Date(2026, 1, 10, 9, m, 0, 0, time.UTC) }
	cpPut(t, s, SnapshotLevel, 1, 1, h(0), 2, map[uint32]byte{1: 1, 2: 1})
	cpPut(t, s, 0, 2, 2, h(1), 2, map[uint32]byte{1: 2})
	cpPut(t, s, 0, 3, 3, h(2), 2, map[uint32]byte{1: 3}) // orphan of the old chain
	// New chain: snapshot 1..4, then level-0 files in the same hour.
	cpPut(t, s, SnapshotLevel, 1, 4, h(3), 2, map[uint32]byte{1: 9, 2: 9})
	cpPut(t, s, 0, 5, 5, h(4), 2, map[uint32]byte{1: 5})
	cpPut(t, s, 0, 6, 6, h(5), 2, map[uint32]byte{1: 6})
	if err := compactHour(ctx, s, "db", now); err != nil {
		t.Fatal(err)
	}
	var l1 []string
	for _, k := range cpKeys(t, s) {
		if k[0] == '1' {
			l1 = append(l1, k)
		}
	}
	want := []string{"1/0000000000000002-0000000000000003.ltx", "1/0000000000000005-0000000000000006.ltx"}
	if !eqStrings(l1, want) {
		t.Fatalf("level 1 = %v, want %v", l1, want)
	}
}

func TestCompactHourSplitsAtGap(t *testing.T) {
	ctx := context.Background()
	s := cpStore(t)
	now := time.Date(2026, 1, 10, 12, 30, 0, 0, time.UTC)
	ts := time.Date(2026, 1, 10, 9, 0, 0, 0, time.UTC)
	cpPut(t, s, 0, 2, 2, ts, 2, map[uint32]byte{1: 2})
	cpPut(t, s, 0, 3, 3, ts, 2, map[uint32]byte{1: 3})
	cpPut(t, s, 0, 5, 5, ts, 2, map[uint32]byte{1: 5})
	if err := compactHour(ctx, s, "db", now); err != nil {
		t.Fatal(err)
	}
	var l1 []string
	for _, k := range cpKeys(t, s) {
		if k[0] == '1' {
			l1 = append(l1, k)
		}
	}
	want := []string{"1/0000000000000002-0000000000000003.ltx", "1/0000000000000005-0000000000000005.ltx"}
	if !eqStrings(l1, want) {
		t.Fatalf("level 1 = %v, want %v", l1, want)
	}
}

func retentionFixture(t *testing.T, snapDays []int) (Store, time.Time) {
	s := cpStore(t)
	now := time.Date(2026, 1, 20, 12, 0, 0, 0, time.UTC)
	day := func(d int) time.Time { return now.AddDate(0, 0, d) }
	txid := uint64(0)
	for _, d := range snapDays {
		txid++
		cpPut(t, s, SnapshotLevel, 1, txid, day(d), 2, map[uint32]byte{1: 1})
		// Two level-0 files and one level-1 after each snapshot.
		cpPut(t, s, 0, txid+1, txid+1, day(d).Add(time.Hour), 2, map[uint32]byte{1: 2})
		cpPut(t, s, 0, txid+2, txid+2, day(d).Add(2*time.Hour), 2, map[uint32]byte{1: 3})
		cpPut(t, s, 1, txid+1, txid+2, day(d).Add(2*time.Hour), 2, map[uint32]byte{1: 3})
		txid += 2
	}
	return s, now
}

func TestRetentionKeepsWindow(t *testing.T) {
	s, now := retentionFixture(t, []int{-9, -8, -1})
	// Snapshots: 1 (day -9), 4 (day -8), 7 (day -1). S = 4.
	if err := applyRetention(context.Background(), s, "db", now, 7*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"0/0000000000000005-0000000000000005.ltx",
		"0/0000000000000006-0000000000000006.ltx",
		"0/0000000000000008-0000000000000008.ltx",
		"0/0000000000000009-0000000000000009.ltx",
		"1/0000000000000005-0000000000000006.ltx",
		"1/0000000000000008-0000000000000009.ltx",
		"9/0000000000000001-0000000000000004.ltx",
		"9/0000000000000001-0000000000000007.ltx",
	}
	if got := cpKeys(t, s); !eqStrings(got, want) {
		t.Fatalf("keys = %v, want %v", got, want)
	}
}

func TestRetentionNoOldSnapshot(t *testing.T) {
	s, now := retentionFixture(t, []int{-3, -1})
	before := cpKeys(t, s)
	if err := applyRetention(context.Background(), s, "db", now, 7*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if got := cpKeys(t, s); !eqStrings(got, before) {
		t.Fatalf("keys changed: %v", got)
	}
}

// blockRangeStore blocks GetRange until the context is cancelled.
type blockRangeStore struct {
	Store
	blocked  atomic.Int32
	released atomic.Int32
}

func (s *blockRangeStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	s.blocked.Add(1)
	<-ctx.Done()
	s.released.Add(1)
	return nil, ctx.Err()
}

// closeWithBlockedMaintenance writes to "a", waits for the sync loop's
// maintenance to block, then stops replication. It returns how long Stop took
// and the blocked count once the close-time maintenance has blocked too.
func closeWithBlockedMaintenance(t *testing.T, h *harness, bs *blockRangeStore) (time.Duration, int32) {
	t.Helper()
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	waitFor(t, "loop maintenance to block", func() bool { return bs.blocked.Load() > 0 })
	c.Close()
	before := bs.blocked.Load()
	start := time.Now()
	h.stop("a", db)
	took := time.Since(start)
	waitFor(t, "close-time maintenance to block", func() bool { return bs.blocked.Load() > before })
	return took, bs.blocked.Load()
}

func newBlockingHarness(t *testing.T) (*harness, *blockRangeStore) {
	var bs *blockRangeStore
	h := newHarness(t, func(o *Options) {
		bs = &blockRangeStore{Store: o.Store}
		o.Store = bs
	})
	return h, bs
}

// Stop returns after the final sync; close-time maintenance runs afterwards.
func TestStopDoesNotWaitForMaintenance(t *testing.T) {
	h, bs := newBlockingHarness(t)
	took, _ := closeWithBlockedMaintenance(t, h, bs)
	if took > time.Second {
		t.Fatalf("stop took %v while maintenance was blocked", took)
	}
	if st := h.state("a"); st.CleanChecksum == nil {
		t.Fatalf("final sync was not clean: %+v", st)
	}
}

// Reopening a database cancels its close-time maintenance before the new
// replicator starts, so the two never overlap.
func TestStartCancelsCloseMaintenance(t *testing.T) {
	h, bs := newBlockingHarness(t)
	_, blocked := closeWithBlockedMaintenance(t, h, bs)
	db := h.open("a")
	defer h.stop("a", db)
	if got := bs.released.Load(); got < blocked {
		t.Fatalf("close-time maintenance still running after Start (released %d of %d)", got, blocked)
	}
}

func TestPurgeCancelsCloseMaintenance(t *testing.T) {
	h, bs := newBlockingHarness(t)
	_, blocked := closeWithBlockedMaintenance(t, h, bs)
	if err := h.svc.Purge(context.Background(), "a", "n"); err != nil {
		t.Fatal(err)
	}
	if got := bs.released.Load(); got < blocked {
		t.Fatalf("close-time maintenance still running after Purge (released %d of %d)", got, blocked)
	}
}

func TestCloseCancelsCloseMaintenance(t *testing.T) {
	h, bs := newBlockingHarness(t)
	_, blocked := closeWithBlockedMaintenance(t, h, bs)
	start := time.Now()
	if err := h.svc.Close(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Close took %v", d)
	}
	if got := bs.released.Load(); got < blocked {
		t.Fatalf("close-time maintenance still running after Close (released %d of %d)", got, blocked)
	}
}

// A failed close-time maintenance suppresses the next one for maintRetry.
func TestCloseMaintenanceBacksOff(t *testing.T) {
	h := newHarness(t, nil)
	fs := &failListStore{Store: h.store}
	fs.fail.Store(true)
	now := time.Now()
	o := h.svc.o
	o.Store = fs
	o.Now = func() time.Time { return now }
	h.svc.o.Now = o.Now
	r := newWALReplicator("m", nil, h.dbPath("m"), o)
	idle := func() bool {
		h.svc.mu.Lock()
		defer h.svc.mu.Unlock()
		return len(h.svc.maint) == 0
	}

	h.svc.queueMaintenance("m", r)
	waitFor(t, "first maintenance", func() bool { return fs.lists.Load() > 0 && idle() })
	n := fs.lists.Load()
	now = now.Add(time.Minute)
	h.svc.queueMaintenance("m", r)
	time.Sleep(50 * time.Millisecond)
	waitFor(t, "queue to drain", idle)
	if got := fs.lists.Load(); got != n {
		t.Fatalf("failed maintenance retried after 1m (%d more Lists)", got-n)
	}
	now = now.Add(maintRetry)
	h.svc.queueMaintenance("m", r)
	waitFor(t, "retry after back-off", func() bool { return fs.lists.Load() > n })
}

// failListStore fails List while fail is set and counts calls.
type failListStore struct {
	Store
	fail  atomic.Bool
	lists atomic.Int32
}

func (s *failListStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	s.lists.Add(1)
	if s.fail.Load() {
		return nil, errors.New("injected list failure")
	}
	return s.Store.List(ctx, prefix)
}

func TestFailedMaintenanceBacksOff(t *testing.T) {
	h := newHarness(t, nil)
	fs := &failListStore{Store: h.store}
	fs.fail.Store(true)
	now := time.Now()
	o := h.svc.o
	o.Store = fs
	o.Now = func() time.Time { return now }
	r := newWALReplicator("m", nil, h.dbPath("m"), o)
	ctx := context.Background()

	r.maintain(ctx, false)
	if fs.lists.Load() == 0 {
		t.Fatal("maintenance did not run")
	}
	n := fs.lists.Load()
	now = now.Add(time.Second)
	r.maintain(ctx, false)
	if got := fs.lists.Load(); got != n {
		t.Fatalf("failed maintenance retried after 1s (%d more Lists)", got-n)
	}
	now = now.Add(maintRetry)
	r.maintain(ctx, false)
	if fs.lists.Load() == n {
		t.Fatal("failed maintenance not retried after the back-off")
	}

	fs.fail.Store(false)
	now = now.Add(maintRetry)
	r.maintain(ctx, false) // succeeds
	n = fs.lists.Load()
	now = now.Add(maintRetry + time.Second)
	r.maintain(ctx, false)
	if got := fs.lists.Load(); got != n {
		t.Fatal("successful maintenance ran again before an hour")
	}
}

// earlyFailStore fails every Put without reading the body, and records
// reads of Get's readers after they were closed.
type earlyFailStore struct {
	Store
	readAfterClose atomic.Bool
}

func (s *earlyFailStore) Put(context.Context, string, io.Reader) error {
	return errors.New("injected put failure")
}

func (s *earlyFailStore) PutIfNotExist(context.Context, string, io.Reader) error {
	return errors.New("injected put failure")
}

func (s *earlyFailStore) PutIfVersion(context.Context, string, io.Reader, string) error {
	return errors.New("injected put failure")
}

func (s *earlyFailStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := s.Store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return &closeTrackingReader{rc: rc, s: s}, nil
}

func (s *earlyFailStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	rc, v, err := s.Store.GetVersioned(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return &closeTrackingReader{rc: rc, s: s}, v, nil
}

type closeTrackingReader struct {
	rc     io.ReadCloser
	s      *earlyFailStore
	closed atomic.Bool
}

func (r *closeTrackingReader) Read(p []byte) (int, error) {
	if r.closed.Load() {
		r.s.readAfterClose.Store(true)
		return 0, errors.New("read after close")
	}
	return r.rc.Read(p)
}

func (r *closeTrackingReader) Close() error {
	r.closed.Store(true)
	return r.rc.Close()
}

// A failed upload must not leave the compactor reading closed files.
func TestCompactRunWaitsForCompactorOnFailedPut(t *testing.T) {
	base := cpStore(t)
	now := time.Date(2026, 1, 10, 12, 30, 0, 0, time.UTC)
	cpPut(t, base, SnapshotLevel, 1, 1, now.Add(-3*time.Hour), 3, map[uint32]byte{1: 1, 2: 1, 3: 1})
	cpPut(t, base, 0, 2, 2, time.Date(2026, 1, 10, 9, 5, 0, 0, time.UTC), 3, map[uint32]byte{2: 2})
	cpPut(t, base, 0, 3, 3, time.Date(2026, 1, 10, 9, 50, 0, 0, time.UTC), 4, map[uint32]byte{4: 3})
	s := &earlyFailStore{Store: base}
	if err := compactHour(context.Background(), s, "db", now); err == nil {
		t.Fatal("compactHour succeeded with a failing store")
	}
	time.Sleep(50 * time.Millisecond) // let a leftover compactor run
	if s.readAfterClose.Load() {
		t.Fatal("the compactor read a file after compactRun closed it")
	}
}
