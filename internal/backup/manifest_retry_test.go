package backup

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// manifestStore fails or blocks manifest Puts, and calls onPut for every Put.
type manifestStore struct {
	Store
	failures atomic.Int32 // manifest Puts left to fail; negative fails all
	puts     atomic.Int32 // manifest Put attempts
	block    atomic.Pointer[chan struct{}]
	onPut    atomic.Pointer[func(key string)]
}

func (s *manifestStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s *manifestStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s *manifestStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s *manifestStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if f := s.onPut.Load(); f != nil {
		(*f)(key)
	}
	if strings.HasSuffix(key, "/manifest.json") {
		s.puts.Add(1)
		for {
			n := s.failures.Load()
			if n == 0 {
				break
			}
			if n < 0 || s.failures.CompareAndSwap(n, n-1) {
				return errors.New("injected manifest failure")
			}
		}
		if ch := s.block.Load(); ch != nil {
			select {
			case <-*ch:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return put(ctx, key, r)
}

func newManifestHarness(t *testing.T) (*harness, *manifestStore) {
	var ms *manifestStore
	h := newHarness(t, func(o *Options) {
		ms = &manifestStore{Store: o.Store}
		o.Store = ms
		o.SyncInterval = time.Hour
	})
	return h, ms
}

func createDB(t *testing.T, h *harness, id string) {
	t.Helper()
	if err := h.meta.CreateDatabase(context.Background(), meta.Database{ID: id, TenantID: "t", CreatedAt: time.Now(), MaxSizeBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
}

func (h *harness) pending() []string {
	h.t.Helper()
	ids, err := h.meta.ListManifestPending(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	return ids
}

func (h *harness) hasManifest(id string) bool {
	ms, err := ReadManifests(context.Background(), h.store)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, m := range ms {
		if m.ID == id {
			return true
		}
	}
	return false
}

func TestSweeperWritesClosedDatabase(t *testing.T) {
	h, _ := newManifestHarness(t)
	createDB(t, h, "a")
	if err := h.meta.MarkManifestPending(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
	h.svc.sweepManifests(context.Background())
	if !h.hasManifest("a") || len(h.pending()) != 0 {
		t.Fatalf("manifest %v pending %v", h.hasManifest("a"), h.pending())
	}
}

func TestSweeperSkipsPurged(t *testing.T) {
	h, ms := newManifestHarness(t)
	if err := h.meta.MarkManifestPending(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
	h.svc.sweepManifests(context.Background())
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d", n)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

type captureHandler struct {
	mu   *sync.Mutex
	recs *[]slog.Record
}

func (c captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (c captureHandler) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	*c.recs = append(*c.recs, r)
	c.mu.Unlock()
	return nil
}
func (c captureHandler) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c captureHandler) WithGroup(string) slog.Handler      { return c }

func TestSweeperLogsOncePerSweep(t *testing.T) {
	h, ms := newManifestHarness(t)
	for _, id := range []string{"a", "b", "c"} {
		createDB(t, h, id)
		if err := h.meta.MarkManifestPending(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	ms.failures.Store(-1)
	var mu sync.Mutex
	var recs []slog.Record
	old := slog.Default()
	slog.SetDefault(slog.New(captureHandler{&mu, &recs}))
	defer slog.SetDefault(old)
	h.svc.sweepManifests(context.Background())
	mu.Lock()
	defer mu.Unlock()
	var errs []slog.Record
	for _, r := range recs {
		if r.Level >= slog.LevelError {
			errs = append(errs, r)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("%d error lines, want 1", len(errs))
	}
	var failed int64 = -1
	errs[0].Attrs(func(a slog.Attr) bool {
		if a.Key == "failed" {
			failed = a.Value.Int64()
		}
		return true
	})
	if failed != 3 {
		t.Fatalf("failed attr %d, want 3", failed)
	}
	if len(h.pending()) != 3 {
		t.Fatalf("pending %v", h.pending())
	}
}

func TestRestoreWritesManifestWithFlag(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	db := h.open("a")
	h.sync("a")
	h.close("a", db)
	h.svc.sweepManifests(context.Background())
	if !h.hasManifest("a") || len(h.pending()) != 0 {
		t.Fatalf("manifest %v pending %v", h.hasManifest("a"), h.pending())
	}
	var duringPut atomic.Pointer[[]string]
	hook := func(key string) {
		if strings.HasSuffix(key, "/manifest.json") {
			p, _ := h.meta.ListManifestPending(context.Background())
			if p == nil {
				p = []string{}
			}
			duringPut.Store(&p)
		}
	}
	ms.onPut.Store(&hook)
	if _, err := h.svc.Restore(context.Background(), "a", nil); err != nil {
		t.Fatal(err)
	}
	p := duringPut.Load()
	if p == nil || !reflect.DeepEqual(*p, []string{"a"}) {
		t.Fatalf("pending during restore manifest put: %v", p)
	}
	if !h.hasManifest("a") || len(h.pending()) != 0 {
		t.Fatalf("manifest %v pending %v", h.hasManifest("a"), h.pending())
	}
}

func TestManifestRewrittenWhenRowChangesDuringPut(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	if err := h.meta.MarkManifestPending(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	var changed atomic.Bool
	hook := func(key string) {
		if strings.HasSuffix(key, "/manifest.json") && changed.CompareAndSwap(false, true) {
			size := int64(4096)
			if _, err := h.meta.UpdateLimits(ctx, "a", meta.Limits{MaxSizeBytes: &size}, time.Now().Add(time.Second)); err != nil {
				t.Error(err)
			}
		}
	}
	ms.onPut.Store(&hook)
	h.svc.sweepManifests(ctx)
	if n := ms.puts.Load(); n != 2 {
		t.Fatalf("manifest puts %d, want 2", n)
	}
	ms.onPut.Store(nil)
	mans, err := ReadManifests(ctx, h.store)
	if err != nil {
		t.Fatal(err)
	}
	if len(mans) != 1 || mans[0].MaxSizeBytes != 4096 {
		t.Fatalf("manifests %+v, want max size 4096", mans)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

func TestChainStartWritesNoManifest(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	d, err := h.meta.GetDatabase(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := clearPending(ctx, h.meta, "a", d.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "chain start", func() bool { return h.state("a").Chain == 1 })
	h.sync("a")
	time.Sleep(100 * time.Millisecond)
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d, want 0", n)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

// pauseManifestPuts blocks manifest Puts until the returned release is called.
// started receives once, when the first manifest Put begins.
func pauseManifestPuts(ms *manifestStore) (started <-chan struct{}, release func()) {
	block := make(chan struct{})
	ms.block.Store(&block)
	st := make(chan struct{}, 1)
	hook := func(key string) {
		if strings.HasSuffix(key, "/manifest.json") {
			select {
			case st <- struct{}{}:
			default:
			}
		}
	}
	ms.onPut.Store(&hook)
	var once sync.Once
	return st, func() { once.Do(func() { close(block) }) }
}

func waitDone(t *testing.T, what string, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func assertBlocked(t *testing.T, what string, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s returned (%v) while the id lock is held", what, err)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestPurgeWinsOverQueuedWrite(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	if err := h.meta.DeleteDatabase(ctx, "a", time.Now()); err != nil {
		t.Fatal(err)
	}

	unlock, err := h.svc.locks.lock(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	purged := make(chan error, 1)
	go func() { purged <- h.svc.Purge(ctx, "a", "n") }()
	assertBlocked(t, "Purge", purged)
	unlock()
	if err := waitDone(t, "Purge", purged); err != nil {
		t.Fatal(err)
	}

	// purged_at is still NULL here, as in server/purge.go before MarkPurged.
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if h.hasManifest("a") {
		t.Fatal("manifest written after purge")
	}
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d, want 0", n)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

func TestOlderUploadCannotLandLast(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	started, release := pauseManifestPuts(ms)
	defer release()

	first := make(chan error, 1)
	go func() { first <- h.svc.WriteManifestOf(ctx, "a") }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("first manifest put did not start")
	}

	size := int64(4096)
	v2, err := h.meta.UpdateLimits(ctx, "a", meta.Limits{MaxSizeBytes: &size}, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	second := make(chan error, 1)
	go func() { second <- h.svc.WriteManifestOf(ctx, "a") }()
	assertBlocked(t, "second WriteManifestOf", second)

	release()
	if err := waitDone(t, "first WriteManifestOf", first); err != nil {
		t.Fatal(err)
	}
	if err := waitDone(t, "second WriteManifestOf", second); err != nil {
		t.Fatal(err)
	}
	if n := ms.puts.Load(); n != 2 {
		t.Fatalf("manifest puts %d, want 2 (v1, then v2 by the first writer)", n)
	}
	mans, err := ReadManifests(ctx, h.store)
	if err != nil {
		t.Fatal(err)
	}
	if len(mans) != 1 || !mans[0].UpdatedAt.Equal(v2.UpdatedAt) || mans[0].MaxSizeBytes != 4096 {
		t.Fatalf("manifests %+v, want updated_at %v", mans, v2.UpdatedAt)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

func TestSweepCanceledLeavesFlag(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	started, release := pauseManifestPuts(ms)
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { h.svc.sweepManifests(ctx); done <- nil }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("manifest put did not start")
	}
	cancel()
	waitDone(t, "sweep", done)
	if p := h.pending(); !reflect.DeepEqual(p, []string{"a"}) {
		t.Fatalf("pending %v, want [a]", p)
	}
}

func TestWriteManifestOfSkipsWhenNotPending(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	d, err := h.meta.GetDatabase(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := clearPending(ctx, h.meta, "a", d.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d, want 0", n)
	}
}

func TestWriteManifestOfSkipsPurgedRow(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	now := time.Now()
	if err := h.meta.DeleteDatabase(ctx, "a", now); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkPurged(ctx, "a", now); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkManifestPending(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d, want 0", n)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

func TestWriteManifestOfLockWaitBounded(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	unlock, err := h.svc.locks.lock(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.svc.WriteManifestOf(ctx, "a") }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err %v, want deadline exceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WriteManifestOf did not return within 1s while the lock was held")
	}
	unlock()
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d, want 0", n)
	}
	if p := h.pending(); !reflect.DeepEqual(p, []string{"a"}) {
		t.Fatalf("pending %v, want [a]", p)
	}
	h.svc.locks.mu.Lock()
	n := len(h.svc.locks.m)
	h.svc.locks.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d locks left in the map, want 0", n)
	}
}

// A row change in the same millisecond as the version being uploaded must not
// be lost: either the writer uploads it, or the flag stays set.
func TestSameMillisecondChangeNotLost(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	v1, err := h.meta.GetDatabase(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	started, release := pauseManifestPuts(ms)
	defer release()

	first := make(chan error, 1)
	go func() { first <- h.svc.WriteManifestOf(ctx, "a") }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("first manifest put did not start")
	}
	size := int64(4096)
	if _, err := h.meta.UpdateLimits(ctx, "a", meta.Limits{MaxSizeBytes: &size}, v1.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	release()
	if err := waitDone(t, "first WriteManifestOf", first); err != nil {
		t.Fatal(err)
	}
	maxSize := func() int64 {
		t.Helper()
		mans, err := ReadManifests(ctx, h.store)
		if err != nil {
			t.Fatal(err)
		}
		if len(mans) != 1 {
			t.Fatalf("manifests %+v", mans)
		}
		return mans[0].MaxSizeBytes
	}
	if got := maxSize(); got != 4096 && len(h.pending()) == 0 {
		t.Fatalf("manifest max size %d and no pending flag: the change is lost", got)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if got := maxSize(); got != 4096 {
		t.Fatalf("manifest max size %d after second write, want 4096", got)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

// Restore writes the manifest even when it could not set the flag, so it
// forces the write; WriteManifestOf does not.
func TestForcedManifestWriteIgnoresFlag(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	d, err := h.meta.GetDatabase(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := clearPending(ctx, h.meta, "a", d.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.writeManifestLocked(ctx, "a", false); err != nil {
		t.Fatal(err)
	}
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("unforced: manifest puts %d, want 0", n)
	}
	if err := h.svc.writeManifestLocked(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	if n := ms.puts.Load(); n != 1 || !h.hasManifest("a") {
		t.Fatalf("forced: manifest puts %d, manifest %v", n, h.hasManifest("a"))
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

// With no deadline on the caller's ctx, manifestTimeout alone bounds the
// wait for the id lock.
func TestWriteManifestOfLockWaitBoundedByOwnTimeout(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	defer SetManifestTimeout(50 * time.Millisecond)()
	unlock, err := h.svc.locks.lock(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	done := make(chan error, 1)
	go func() { done <- h.svc.WriteManifestOf(context.Background(), "a") }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err %v, want deadline exceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WriteManifestOf did not return while the lock was held")
	}
	if n := ms.puts.Load(); n != 0 {
		t.Fatalf("manifest puts %d, want 0", n)
	}
	if p := h.pending(); !reflect.DeepEqual(p, []string{"a"}) {
		t.Fatalf("pending %v, want [a]", p)
	}
}

func TestSweepLogsProgress(t *testing.T) {
	h, _ := newManifestHarness(t)
	for _, id := range []string{"a", "b", "c"} {
		createDB(t, h, id)
	}
	setVar(t, &sweepProgressInterval, 0)
	var mu sync.Mutex
	var recs []slog.Record
	old := slog.Default()
	slog.SetDefault(slog.New(captureHandler{&mu, &recs}))
	defer slog.SetDefault(old)
	h.svc.sweepManifests(context.Background())
	mu.Lock()
	defer mu.Unlock()
	var last map[string]int64
	n := 0
	for _, r := range recs {
		if r.Level != slog.LevelInfo || r.Message != "backup: manifest sweep progress" {
			continue
		}
		n++
		last = map[string]int64{}
		r.Attrs(func(a slog.Attr) bool {
			last[a.Key] = a.Value.Int64()
			return true
		})
	}
	if n == 0 {
		t.Fatal("no progress line")
	}
	if last["done"] != 3 || last["failed"] != 0 || last["total"] != 3 {
		t.Fatalf("last progress %v, want done 3 failed 0 total 3", last)
	}
}
