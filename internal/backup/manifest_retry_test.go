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
	return s.Store.Put(ctx, key, r)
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

func TestChainStartMarksThenClears(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	var duringSnapshot atomic.Pointer[[]string]
	hook := func(key string) {
		if strings.Contains(key, "/ltx/") && duringSnapshot.Load() == nil {
			p, _ := h.meta.ListManifestPending(context.Background())
			if p == nil {
				p = []string{}
			}
			duringSnapshot.Store(&p)
		}
	}
	ms.onPut.Store(&hook)
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "manifest", func() bool { return h.hasManifest("a") && len(h.pending()) == 0 })
	p := duringSnapshot.Load()
	if p == nil || !reflect.DeepEqual(*p, []string{"a"}) {
		t.Fatalf("pending during snapshot put: %v", p)
	}
}

func TestManifestRetriedAfterSync(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	ms.failures.Store(3)
	db := h.open("a")
	defer h.close("a", db)
	for i := 0; i < 20 && !(h.hasManifest("a") && len(h.pending()) == 0); i++ {
		h.sync("a")
		time.Sleep(20 * time.Millisecond)
	}
	waitFor(t, "manifest and cleared flag", func() bool { return h.hasManifest("a") && len(h.pending()) == 0 })
	if n := ms.puts.Load(); n < 4 {
		t.Fatalf("manifest puts %d, want at least 4", n)
	}
}

func TestManifestRetryDoesNotBlockSync(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	ms.failures.Store(1) // the first write, by the retry after the chain start, fails; later writes block
	ch := make(chan struct{})
	ms.block.Store(&ch)
	released := false
	release := func() {
		if !released {
			released = true
			close(ch)
		}
	}
	defer release()
	db := h.open("a")
	waitFor(t, "manifest put in flight", func() bool {
		h.sync("a") // each sync after the failed write starts a retry
		return ms.puts.Load() >= 2
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.sync("a")
		h.sync("a")
		h.svc.Stop("a")
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Sync or Stop blocked on the manifest write")
	}
	release()
	waitFor(t, "retry finished", func() bool { return h.hasManifest("a") && len(h.pending()) == 0 })
	db.Close()
}

func TestReopenedDatabaseGetsPendingManifest(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	db := h.open("a")
	h.sync("a")
	h.close("a", db)
	waitFor(t, "manifest", func() bool { return h.hasManifest("a") && len(h.pending()) == 0 })
	// A restart after a failed write: no manifest, flag set.
	if err := h.store.Delete(ctx, ManifestKey("a")); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkManifestPending(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	db = h.open("a")
	defer h.close("a", db)
	h.sync("a")
	h.svc.sweepManifests(ctx)
	if !h.hasManifest("a") || len(h.pending()) != 0 {
		t.Fatalf("manifest %v pending %v", h.hasManifest("a"), h.pending())
	}
}

func TestReplicatorLogsManifestFailureOnceAtError(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	ms.failures.Store(-1)
	var mu sync.Mutex
	var recs []slog.Record
	old := slog.Default()
	slog.SetDefault(slog.New(captureHandler{&mu, &recs}))
	defer slog.SetDefault(old)
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "chain", func() bool { return h.state("a").Chain == 1 })
	for i := 0; i < 4; i++ {
		before := ms.puts.Load()
		h.sync("a")
		waitFor(t, "retry attempt", func() bool { return ms.puts.Load() > before && !h.rep("a").manifestBusy.Load() })
	}
	mu.Lock()
	defer mu.Unlock()
	var nerr, ndebug int
	for _, r := range recs {
		if r.Message != "backup: write manifest" {
			continue
		}
		switch {
		case r.Level >= slog.LevelError:
			nerr++
		case r.Level == slog.LevelDebug:
			ndebug++
		}
	}
	if nerr != 1 || ndebug < 3 {
		t.Fatalf("error lines %d, debug lines %d; want 1 and at least 3", nerr, ndebug)
	}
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
	waitFor(t, "chain manifest", func() bool { return h.hasManifest("a") && len(h.pending()) == 0 })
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

func TestServiceCloseCancelsManifestRetry(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	ch := make(chan struct{})
	ms.block.Store(&ch) // never released: only cancellation ends the write
	var mu sync.Mutex
	var recs []slog.Record
	old := slog.Default()
	slog.SetDefault(slog.New(captureHandler{&mu, &recs}))
	defer slog.SetDefault(old)
	db := h.open("a")
	defer db.Close()
	waitFor(t, "retry in flight", func() bool { return ms.puts.Load() >= 1 })
	rep := h.rep("a")
	done := make(chan struct{})
	go func() { defer close(done); h.svc.Close() }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not cancel the manifest retry")
	}
	if rep.manifestBusy.Load() {
		t.Fatal("retry still running after Close")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, r := range recs {
		if r.Message == "backup: write manifest" {
			t.Fatalf("logged a failure caused by shutdown: %v", r.Level)
		}
	}
	if len(h.pending()) != 1 {
		t.Fatalf("pending flag cleared: %v", h.pending())
	}
}
