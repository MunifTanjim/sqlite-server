package dbmanager

import (
	"context"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

type fakeEngine struct {
	mu      sync.Mutex
	opens   map[string]int
	closes  map[string]int
	live    map[string]int
	openErr error
	maxLive int

	gate    chan struct{} // if set, Open blocks until it is closed
	entered chan struct{} // if set, receives one value per blocked Open
	faults  []string
}

func (f *fakeEngine) fault(msg string) {
	f.mu.Lock()
	f.faults = append(f.faults, msg)
	f.mu.Unlock()
}

func (f *fakeEngine) checkFaults(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.faults) > 0 {
		t.Fatalf("engine faults: %v", f.faults)
	}
	if f.maxLive > 1 {
		t.Fatalf("same path live concurrently: %d", f.maxLive)
	}
}

func newFake() *fakeEngine {
	return &fakeEngine{opens: map[string]int{}, closes: map[string]int{}, live: map[string]int{}}
}

func (f *fakeEngine) Open(path string, _ engine.OpenOptions) (engine.DB, error) {
	if f.gate != nil {
		f.entered <- struct{}{}
		<-f.gate
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.openErr != nil {
		return nil, f.openErr
	}
	f.opens[path]++
	f.live[path]++
	if f.live[path] > f.maxLive {
		f.maxLive = f.live[path]
	}
	return &fakeDB{f: f, path: path}, nil
}

func (f *fakeEngine) counts(path string) (opens, closes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens[path], f.closes[path]
}

type fakeDB struct {
	f      *fakeEngine
	path   string
	closed atomic.Bool
}

func (d *fakeDB) Connect() (engine.Conn, error) {
	if d.closed.Load() {
		d.f.fault("Connect on closed DB")
	}
	return nil, nil
}

func (d *fakeDB) Close() error {
	if !d.closed.CompareAndSwap(false, true) {
		d.f.fault("double close")
		return nil
	}
	d.f.mu.Lock()
	d.f.closes[d.path]++
	d.f.live[d.path]--
	d.f.mu.Unlock()
	return nil
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func newMgr(t *testing.T, f *fakeEngine, o Options) (*Manager, string) {
	t.Helper()
	dir := t.TempDir()
	m := New(f, dir, o)
	t.Cleanup(func() { m.Close() })
	return m, dir
}

func dbPath(dir, id string) string { return filepath.Join(dir, "dbs", id, "data.db") }

func TestConcurrentAcquireOpensOnce(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: 50 * time.Millisecond})
	var wg sync.WaitGroup
	handles := make([]*Handle, 100)
	for i := range handles {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
			if err != nil {
				t.Error(err)
				return
			}
			handles[i] = h
		}()
	}
	wg.Wait()
	if o, _ := f.counts(dbPath(dir, "a")); o != 1 {
		t.Fatalf("opens = %d, want 1", o)
	}
	if m.OpenCount() != 1 {
		t.Fatalf("OpenCount = %d", m.OpenCount())
	}
	for _, h := range handles {
		h.Release()
	}
	eventually(t, "idle close", func() bool { _, c := f.counts(dbPath(dir, "a")); return c == 1 })
	eventually(t, "OpenCount 0", func() bool { return m.OpenCount() == 0 })
}

func TestDirectoryCreated0700(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{})
	h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Release()
	st, err := os.Stat(filepath.Dir(dbPath(dir, "a")))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o700 {
		t.Fatalf("perm = %v", st.Mode().Perm())
	}
}

func TestReferencedNotClosedByIdle(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: 20 * time.Millisecond})
	h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("referenced db closed by idle")
	}
	if _, err := h.Connect(); err != nil {
		t.Fatal(err)
	}
	h.Release()
	eventually(t, "idle close", func() bool { _, c := f.counts(dbPath(dir, "a")); return c == 1 })
}

func TestLRUEviction(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour, MaxOpen: 2})
	ctx := context.Background()
	acq := func(id string) *Handle {
		h, err := m.Acquire(ctx, id, engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	a, b := acq("a"), acq("b")
	a.Release()
	b.Release() // a is least recently used
	c := acq("c")
	defer c.Release()
	if _, cl := f.counts(dbPath(dir, "a")); cl != 1 {
		t.Fatal("a not evicted")
	}
	if _, cl := f.counts(dbPath(dir, "b")); cl != 0 {
		t.Fatal("b evicted")
	}
	if m.OpenCount() != 2 {
		t.Fatalf("OpenCount = %d", m.OpenCount())
	}
}

func TestReferencedNotEvicted(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour, MaxOpen: 2})
	ctx := context.Background()
	a, _ := m.Acquire(ctx, "a", engine.OpenOptions{})
	b, _ := m.Acquire(ctx, "b", engine.OpenOptions{})
	c, err := m.Acquire(ctx, "c", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		if _, cl := f.counts(dbPath(dir, id)); cl != 0 {
			t.Fatalf("%s closed while referenced", id)
		}
	}
	a.Release()
	b.Release()
	c.Release()
}

func TestRemoveWhileReferenced(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	h, _ := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err := m.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("closed while referenced")
	}
	h.Release()
	if _, c := f.counts(dbPath(dir, "a")); c != 1 {
		t.Fatal("not closed after last release")
	}
	h2, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h2.Release()
	if o, _ := f.counts(dbPath(dir, "a")); o != 2 {
		t.Fatalf("opens = %d, want 2", o)
	}
}

func TestRemoveUnreferencedAndUnknown(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour})
	h, _ := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	h.Release()
	if err := m.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if _, c := f.counts(dbPath(dir, "a")); c != 1 {
		t.Fatal("not closed")
	}
	if err := m.Remove("nope"); err != nil {
		t.Fatal(err)
	}
	if err := m.Remove("../x"); !errors.Is(err, meta.ErrInvalidID) {
		t.Fatalf("err = %v", err)
	}
}

func TestAcquireWaitsForRemovedToClose(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	h, _ := m.Acquire(ctx, "a", engine.OpenOptions{})
	m.Remove("a")
	type result struct {
		h   *Handle
		err error
	}
	done := make(chan result, 1)
	go func() {
		h2, err := m.Acquire(ctx, "a", engine.OpenOptions{})
		done <- result{h2, err}
	}()
	// The second Acquire must stay blocked while the first handle is held.
	select {
	case <-done:
		t.Fatal("Acquire returned before removed db closed")
	case <-time.After(100 * time.Millisecond):
	}
	h.Release()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		r.h.Release()
	case <-time.After(5 * time.Second):
		t.Fatal("Acquire did not unblock")
	}
	f.checkFaults(t)
}

func TestInvalidID(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{})
	_, err := m.Acquire(context.Background(), "../x", engine.OpenOptions{})
	if !errors.Is(err, meta.ErrInvalidID) {
		t.Fatalf("err = %v", err)
	}
	ents, _ := os.ReadDir(dir)
	if len(ents) != 0 {
		t.Fatalf("created %v", ents)
	}
	if _, err := os.Stat(filepath.Join(dir, "..", "x")); err == nil {
		t.Fatal("escaped")
	}
}

func TestOpenErrorNotCached(t *testing.T) {
	f := newFake()
	f.openErr = errors.New("boom")
	m, _ := newMgr(t, f, Options{})
	if _, err := m.Acquire(context.Background(), "a", engine.OpenOptions{}); err == nil {
		t.Fatal("expected error")
	}
	if m.OpenCount() != 0 {
		t.Fatal("failed open cached")
	}
	f.mu.Lock()
	f.openErr = nil
	f.mu.Unlock()
	h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
}

func TestHandleAfterRelease(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	h, _ := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	h.Release()
	h.Release() // idempotent
	if _, err := h.Connect(); !errors.Is(err, ErrReleased) {
		t.Fatalf("err = %v", err)
	}
	h2, _ := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	h2.Release()
}

func TestManagerClose(t *testing.T) {
	f := newFake()
	dir := t.TempDir()
	m := New(f, dir, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	a, _ := m.Acquire(ctx, "a", engine.OpenOptions{})
	b, _ := m.Acquire(ctx, "b", engine.OpenOptions{})
	b.Release()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if _, c := f.counts(dbPath(dir, "b")); c != 1 {
		t.Fatal("b not closed")
	}
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("a closed while referenced")
	}
	a.Release()
	if _, c := f.counts(dbPath(dir, "a")); c != 1 {
		t.Fatal("a not closed on release")
	}
	if _, err := m.Acquire(ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAcquireContextCanceled(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.Acquire(ctx, "a", engine.OpenOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestRealEnginePersistence(t *testing.T) {
	m := New(enginetest.Engine(t), t.TempDir(), Options{IdleTimeout: time.Hour})
	defer m.Close()
	ctx := context.Background()
	h, err := m.Acquire(ctx, "real", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := h.Connect()
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CREATE TABLE t(x)", "INSERT INTO t VALUES (42)"} {
		if _, err := c.Execute(ctx, engine.Stmt{SQL: q}, nil); err != nil {
			t.Fatal(err)
		}
	}
	c.Close()
	h.Release()
	if err := m.Remove("real"); err != nil {
		t.Fatal(err)
	}
	if m.OpenCount() != 0 {
		t.Fatal("still open")
	}

	h, err = m.Acquire(ctx, "real", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Release()
	c, err = h.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sink := &collect{}
	if _, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT x FROM t", WantRows: true}, sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.rows) != 1 || sink.rows[0][0].Int != 42 {
		t.Fatalf("rows = %+v", sink.rows)
	}
}

type collect struct{ rows [][]engine.Value }

func (c *collect) Begin([]engine.Col) error { return nil }
func (c *collect) Row(r []engine.Value) error {
	c.rows = append(c.rows, append([]engine.Value(nil), r...))
	return nil
}

func newGated() *fakeEngine {
	f := newFake()
	f.gate = make(chan struct{})
	f.entered = make(chan struct{}, 1000)
	return f
}

func waitEntered(t *testing.T, f *fakeEngine) {
	t.Helper()
	select {
	case <-f.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Open not entered")
	}
}

type acqResult struct {
	h   *Handle
	err error
}

func acquireAsync(m *Manager, ctx context.Context, id string) chan acqResult {
	ch := make(chan acqResult, 1)
	go func() {
		h, err := m.Acquire(ctx, id, engine.OpenOptions{})
		ch <- acqResult{h, err}
	}()
	return ch
}

func waitResult(t *testing.T, ch chan acqResult) acqResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("Acquire did not return")
		return acqResult{}
	}
}

// waitRefs polls until the entry for id has n references.
func waitRefs(t *testing.T, m *Manager, id string, n int) {
	t.Helper()
	eventually(t, "refs", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		e := m.entries[id]
		return e != nil && e.refs == n
	})
}

func TestInflightOpenWaitersShareDB(t *testing.T) {
	f := newGated()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	first := acquireAsync(m, ctx, "a")
	waitEntered(t, f)
	var chs []chan acqResult
	for i := 0; i < 5; i++ {
		chs = append(chs, acquireAsync(m, ctx, "a"))
	}
	waitRefs(t, m, "a", 6)
	close(f.gate)
	r0 := waitResult(t, first)
	if r0.err != nil {
		t.Fatal(r0.err)
	}
	hs := []*Handle{r0.h}
	for _, ch := range chs {
		r := waitResult(t, ch)
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.h.e.db != r0.h.e.db {
			t.Fatal("waiter got a different DB")
		}
		hs = append(hs, r.h)
	}
	if o, _ := f.counts(dbPath(dir, "a")); o != 1 {
		t.Fatalf("opens = %d", o)
	}
	for _, h := range hs {
		h.Release()
	}
	f.checkFaults(t)
}

func TestCtxCancelWhileWaitingOnOpen(t *testing.T) {
	f := newGated()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	first := acquireAsync(m, context.Background(), "a")
	waitEntered(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	w := acquireAsync(m, ctx, "a")
	waitRefs(t, m, "a", 2)
	cancel()
	if r := waitResult(t, w); !errors.Is(r.err, context.Canceled) || r.h != nil {
		t.Fatalf("got %+v", r)
	}
	waitRefs(t, m, "a", 1)
	close(f.gate)
	r := waitResult(t, first)
	if r.err != nil {
		t.Fatal(r.err)
	}
	waitRefs(t, m, "a", 1)
	r.h.Release()
	m.mu.Lock()
	e := m.entries["a"]
	ok := e.refs == 0 && e.elem != nil
	m.mu.Unlock()
	if !ok {
		t.Fatal("entry not idle with zero refs")
	}
	f.checkFaults(t)
}

func TestOpenFailureWithWaiters(t *testing.T) {
	f := newGated()
	f.openErr = errors.New("boom")
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	first := acquireAsync(m, ctx, "a")
	waitEntered(t, f)
	var chs []chan acqResult
	for i := 0; i < 4; i++ {
		chs = append(chs, acquireAsync(m, ctx, "a"))
	}
	waitRefs(t, m, "a", 5)
	close(f.gate)
	for _, ch := range append(chs, first) {
		if r := waitResult(t, ch); r.err == nil || r.h != nil {
			t.Fatalf("got %+v", r)
		}
	}
	if m.OpenCount() != 0 {
		t.Fatal("failed entry remains")
	}
	f.mu.Lock()
	f.openErr = nil
	f.mu.Unlock()
	r := waitResult(t, acquireAsync(m, ctx, "a"))
	if r.err != nil {
		t.Fatal(r.err)
	}
	r.h.Release()
}

func TestRemoveDuringOpen(t *testing.T) {
	f := newGated()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour})
	first := acquireAsync(m, context.Background(), "a")
	waitEntered(t, f)
	if err := m.Remove("a"); err != nil {
		t.Fatal(err)
	}
	close(f.gate)
	r := waitResult(t, first)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if _, err := r.h.Connect(); err != nil {
		t.Fatal(err)
	}
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("closed while referenced")
	}
	r.h.Release()
	if _, c := f.counts(dbPath(dir, "a")); c != 1 {
		t.Fatal("not closed after release")
	}
	f.checkFaults(t)
}

func TestManagerCloseDuringOpen(t *testing.T) {
	f := newGated()
	dir := t.TempDir()
	m := New(f, dir, Options{IdleTimeout: time.Hour})
	first := acquireAsync(m, context.Background(), "a")
	waitEntered(t, f)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	close(f.gate)
	r := waitResult(t, first)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("closed while referenced")
	}
	r.h.Release()
	if _, c := f.counts(dbPath(dir, "a")); c != 1 {
		t.Fatal("not closed after release")
	}
	f.checkFaults(t)
}

func TestAcquireRacingClose(t *testing.T) {
	for i := 0; i < 50; i++ {
		f := newFake()
		m := New(f, t.TempDir(), Options{IdleTimeout: time.Hour})
		var wg sync.WaitGroup
		for j := 0; j < 8; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
				if err != nil {
					if !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
					return
				}
				if _, err := h.Connect(); err != nil {
					t.Error(err)
				}
				h.Release()
			}()
		}
		m.Close()
		wg.Wait()
		f.mu.Lock()
		live := f.live
		f.mu.Unlock()
		for p, n := range live {
			if n != 0 {
				t.Fatalf("%s still live: %d", p, n)
			}
		}
		f.checkFaults(t)
	}
}

func TestStress(t *testing.T) {
	f := newFake()
	m := New(f, t.TempDir(), Options{IdleTimeout: 2 * time.Millisecond, MaxOpen: 2})
	ids := []string{"a", "b", "c", "d", "e"}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 400; i++ {
				id := ids[rng.Intn(len(ids))]
				switch rng.Intn(6) {
				case 0:
					m.Remove(id)
				default:
					h, err := m.Acquire(context.Background(), id, engine.OpenOptions{})
					if err != nil {
						t.Error(err)
						return
					}
					if _, err := h.Connect(); err != nil {
						t.Error(err)
					}
					if rng.Intn(3) == 0 {
						time.Sleep(time.Duration(rng.Intn(3)) * time.Millisecond)
					}
					h.Release()
				}
			}
		}(int64(g))
	}
	wg.Wait()
	m.Close()
	f.checkFaults(t)
	f.mu.Lock()
	defer f.mu.Unlock()
	for p, n := range f.live {
		if n != 0 {
			t.Fatalf("%s still live: %d", p, n)
		}
	}
}

type closeLog struct {
	mu  sync.Mutex
	ids []string
}

func (c *closeLog) add(id string) {
	c.mu.Lock()
	c.ids = append(c.ids, id)
	c.mu.Unlock()
}

func (c *closeLog) get() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ids...)
}

func TestOnCloseFiresOncePerClose(t *testing.T) {
	f := newFake()
	log := &closeLog{}
	var m *Manager
	var openInCallback atomic.Value
	m, _ = newMgr(t, f, Options{IdleTimeout: 20 * time.Millisecond, MaxOpen: 2, OnClose: func(id string) {
		openInCallback.Store(m.OpenIDs()) // must not deadlock
		log.add(id)
	}})
	ctx := context.Background()
	acq := func(id string) *Handle {
		h, err := m.Acquire(ctx, id, engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	// idle close
	acq("a").Release()
	eventually(t, "idle close", func() bool { return len(log.get()) == 1 })
	if got := log.get(); got[0] != "a" {
		t.Fatalf("got %v", got)
	}
	// Remove
	h := acq("b")
	if err := m.Remove("b"); err != nil {
		t.Fatal(err)
	}
	if len(log.get()) != 1 {
		t.Fatalf("fired while referenced: %v", log.get())
	}
	h.Release()
	eventually(t, "remove close", func() bool { return len(log.get()) == 2 })
	time.Sleep(100 * time.Millisecond)
	if got := log.get(); len(got) != 2 {
		t.Fatalf("want 2 closes, got %v", got)
	}
}

func TestOnCloseOnEvictionAndManagerClose(t *testing.T) {
	f := newFake()
	log := &closeLog{}
	dir := t.TempDir()
	m := New(f, dir, Options{IdleTimeout: time.Hour, MaxOpen: 1, OnClose: log.add})
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		h, err := m.Acquire(ctx, id, engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		h.Release()
	}
	if got := log.get(); len(got) != 1 || got[0] != "a" {
		t.Fatalf("eviction: got %v", got)
	}
	m.Close()
	if got := log.get(); len(got) != 2 || got[1] != "b" {
		t.Fatalf("close: got %v", got)
	}
}

func TestOpenIDs(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	if ids := m.OpenIDs(); len(ids) != 0 {
		t.Fatalf("got %v", ids)
	}
	ha, _ := m.Acquire(ctx, "a", engine.OpenOptions{})
	hb, _ := m.Acquire(ctx, "b", engine.OpenOptions{})
	defer ha.Release()
	got := m.OpenIDs()
	slices.Sort(got)
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("got %v", got)
	}
	m.Remove("b")
	hb.Release()
	eventually(t, "b gone", func() bool { return slices.Equal(m.OpenIDs(), []string{"a"}) })
}

func TestClientOpen(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	hi, err := m.AcquireInternal(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if m.ClientOpen("a") {
		t.Fatal("an internal open counts as a client's")
	}
	hc, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hc.Release()
	hi.Release()
	if !m.ClientOpen("a") {
		t.Fatal("a client's open not reported while the database stays open")
	}
	if m.ClientOpen("b") {
		t.Fatal("unknown database reported open")
	}
}

type eventLog struct {
	mu sync.Mutex
	ev []string
}

func (l *eventLog) add(s string) {
	l.mu.Lock()
	l.ev = append(l.ev, s)
	l.mu.Unlock()
}

func (l *eventLog) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.ev...)
}

func TestOnOpenAndBeforeCloseOrder(t *testing.T) {
	f := newFake()
	l := &eventLog{}
	m, _ := newMgr(t, f, Options{
		IdleTimeout: time.Hour,
		OnOpen: func(id string, db engine.DB) {
			if db == nil {
				t.Error("OnOpen: nil db")
			}
			l.add("open:" + id)
		},
		BeforeClose: func(id string, db engine.DB) {
			if db == nil || db.(*fakeDB).closed.Load() {
				t.Error("BeforeClose: db nil or already closed")
			}
			l.add("before:" + id)
		},
		OnClose: func(id string) { l.add("close:" + id) },
	})
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		h2, err := m.Acquire(ctx, "a", engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		h2.Release()
		h.Release()
		if err := m.Remove("a"); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"open:a", "before:a", "close:a", "open:a", "before:a", "close:a"}
	if got := l.get(); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	f.checkFaults(t)
}

func TestOnOpenRaceCalledOnce(t *testing.T) {
	f := newFake()
	f.gate = make(chan struct{})
	f.entered = make(chan struct{}, 8)
	var opens atomic.Int32
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour, OnOpen: func(string, engine.DB) { opens.Add(1) }})
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
			if err != nil {
				t.Error(err)
				return
			}
			if opens.Load() != 1 {
				t.Errorf("Acquire returned before OnOpen finished")
			}
			h.Release()
		}()
	}
	<-f.entered
	close(f.gate)
	wg.Wait()
	if n := opens.Load(); n != 1 {
		t.Fatalf("OnOpen called %d times", n)
	}
}

func TestExclusiveBlocksAcquire(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	err = m.Exclusive(ctx, "a", func() error {
		if _, c := f.counts(dbPath(dir, "a")); c != 1 {
			t.Errorf("db not closed inside fn: closes=%d", c)
		}
		if _, err := m.Acquire(ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrUnavailable) {
			t.Errorf("Acquire during fn: %v", err)
		}
		if _, err := m.Acquire(ctx, "other", engine.OpenOptions{}); err != nil {
			t.Errorf("other id: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	h, err = m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatalf("Acquire after: %v", err)
	}
	h.Release()
	if o, _ := f.counts(dbPath(dir, "a")); o != 2 {
		t.Fatalf("opens=%d, want 2", o)
	}
}

func TestExclusiveReturnsFnError(t *testing.T) {
	m, _ := newMgr(t, newFake(), Options{})
	want := errors.New("boom")
	if err := m.Exclusive(context.Background(), "a", func() error { return want }); !errors.Is(err, want) {
		t.Fatalf("got %v", err)
	}
	h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
}

func TestExclusiveWaitsForHandles(t *testing.T) {
	f := newFake()
	l := &eventLog{}
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour, BeforeClose: func(id string, _ engine.DB) { l.add("before") }})
	ctx := context.Background()
	h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var ran atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- m.Exclusive(ctx, "a", func() error {
			l.add("fn")
			ran.Store(true)
			return nil
		})
	}()
	waitFor(t, "block set", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.blocked["a"]
	})
	if ran.Load() {
		t.Fatal("fn ran while handle outstanding")
	}
	if _, err := m.Acquire(ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Acquire while waiting: %v", err)
	}
	h.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := l.get(); !slices.Equal(got, []string{"before", "fn"}) {
		t.Fatalf("got %v", got)
	}
}

func TestExclusiveDrainingRepeatsUntilClosed(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- m.ExclusiveDraining(ctx, "a", func() {
			// Release only on the third call: a handle that appears after the
			// first drain must still be drained.
			if calls.Add(1) == 3 {
				if _, err := m.Acquire(ctx, "a", engine.OpenOptions{}); !errors.Is(err, ErrUnavailable) {
					t.Errorf("Acquire in drain: %v", err)
				}
				h.Release()
			}
		}, func() error { return nil })
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ExclusiveDraining did not return")
	}
	if calls.Load() < 3 {
		t.Fatalf("drain called %d times", calls.Load())
	}
}

func TestExclusiveContextCanceled(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	var ran atomic.Bool
	err = m.Exclusive(cctx, "a", func() error { ran.Store(true); return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if ran.Load() {
		t.Fatal("fn ran")
	}
	h.Release() // entry was marked removed; closes now
	h2, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatalf("block not lifted: %v", err)
	}
	h2.Release()
	if err := m.Exclusive(ctx, "a", func() error { return nil }); err != nil {
		t.Fatalf("Exclusive after cancel: %v", err)
	}
}

func TestExclusiveConcurrent(t *testing.T) {
	f := newFake()
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour})
	ctx := context.Background()
	in := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- m.Exclusive(ctx, "a", func() error { close(in); <-release; return nil })
	}()
	<-in
	if err := m.Exclusive(ctx, "a", func() error { t.Error("second fn ran"); return nil }); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("second Exclusive: %v", err)
	}
	// A different id is unaffected.
	if err := m.Exclusive(ctx, "b", func() error { return nil }); err != nil {
		t.Fatalf("other id: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := m.Exclusive(ctx, "a", func() error { return nil }); err != nil {
		t.Fatalf("after release: %v", err)
	}
}

func TestExclusiveBlocksConcurrentAcquire(t *testing.T) {
	f := newFake()
	m, dir := newMgr(t, f, Options{IdleTimeout: 5 * time.Millisecond, MaxOpen: 1})
	ctx := context.Background()
	err := m.Exclusive(ctx, "a", func() error {
		errc := make(chan error, 1)
		go func() {
			_, err := m.Acquire(ctx, "a", engine.OpenOptions{})
			errc <- err
		}()
		if err := <-errc; !errors.Is(err, ErrUnavailable) {
			t.Errorf("Acquire from another goroutine: %v", err)
		}
		time.Sleep(30 * time.Millisecond) // let the janitor tick
		if o, _ := f.counts(dbPath(dir, "a")); o != 0 {
			t.Errorf("db opened during Exclusive: opens=%d", o)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestExclusiveDuringOpen(t *testing.T) {
	f := newFake()
	f.gate = make(chan struct{})
	f.entered = make(chan struct{}, 1)
	l := &eventLog{}
	m, _ := newMgr(t, f, Options{
		IdleTimeout: time.Hour,
		BeforeClose: func(string, engine.DB) { l.add("before") },
	})
	ctx := context.Background()
	hc := make(chan *Handle, 1)
	go func() {
		h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
		if err != nil {
			t.Error(err)
		}
		hc <- h
	}()
	<-f.entered
	done := make(chan error, 1)
	go func() {
		done <- m.Exclusive(ctx, "a", func() error { l.add("fn"); return nil })
	}()
	waitFor(t, "block set", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.blocked["a"]
	})
	select {
	case err := <-done:
		t.Fatalf("Exclusive returned during open: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if got := l.get(); len(got) != 0 {
		t.Fatalf("events during open: %v", got)
	}
	close(f.gate)
	h := <-hc
	if h == nil {
		t.FailNow()
	}
	select {
	case err := <-done:
		t.Fatalf("Exclusive returned while handle held: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	h.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := l.get(); !slices.Equal(got, []string{"before", "fn"}) {
		t.Fatalf("got %v", got)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestExclusiveAfterManagerClose(t *testing.T) {
	m, _ := newMgr(t, newFake(), Options{})
	m.Close()
	if err := m.Exclusive(context.Background(), "a", func() error { t.Error("ran"); return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestCloseRunsBeforeCloseInParallel(t *testing.T) {
	setCloseConcurrency(t, 4)
	f := newFake()
	var cur, peak atomic.Int32
	const n, hold = 12, 50 * time.Millisecond
	m, _ := newMgr(t, f, Options{
		IdleTimeout: time.Hour,
		BeforeClose: func(string, engine.DB) {
			c := cur.Add(1)
			for {
				p := peak.Load()
				if c <= p || peak.CompareAndSwap(p, c) {
					break
				}
			}
			time.Sleep(hold)
			cur.Add(-1)
		},
	})
	ctx := context.Background()
	for i := 0; i < n; i++ {
		h, err := m.Acquire(ctx, string(rune('a'+i)), engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		h.Release()
	}
	start := time.Now()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d >= n*hold/2 {
		t.Fatalf("Close took %v; BeforeClose ran serially", d)
	}
	if p := peak.Load(); p < 2 || p > 4 {
		t.Fatalf("peak concurrent BeforeClose = %d, want 2..4", p)
	}
	f.checkFaults(t)
}

func setCloseConcurrency(t *testing.T, n int) {
	old := closeConcurrency
	closeConcurrency = n
	t.Cleanup(func() { closeConcurrency = old })
}

func TestIdleClosesRunInParallel(t *testing.T) {
	setCloseConcurrency(t, 4)
	f := newFake()
	const n, want = 8, 4
	var cur, peak, closed atomic.Int32
	reached := make(chan struct{})
	var once sync.Once
	m, _ := newMgr(t, f, Options{
		IdleTimeout: 200 * time.Millisecond,
		BeforeClose: func(string, engine.DB) {
			c := cur.Add(1)
			for {
				p := peak.Load()
				if c <= p || peak.CompareAndSwap(p, c) {
					break
				}
			}
			if c == want {
				once.Do(func() { close(reached) })
			}
			select {
			case <-reached:
			case <-time.After(2 * time.Second):
			}
			cur.Add(-1)
		},
		OnClose: func(string) { closed.Add(1) },
	})
	ctx := context.Background()
	var hs []*Handle
	for i := 0; i < n; i++ {
		h, err := m.Acquire(ctx, string(rune('a'+i)), engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
	}
	for _, h := range hs {
		h.Release()
	}
	eventually(t, "all idle closes", func() bool { return closed.Load() == n })
	select {
	case <-reached:
	default:
		t.Fatalf("never reached %d concurrent BeforeClose hooks", want)
	}
	if p := peak.Load(); p != want {
		t.Fatalf("peak concurrent BeforeClose = %d, want %d", p, want)
	}
}

// approvals is a CanIdleClose driven by a map; unset ids are not approved.
type approvals struct {
	mu sync.Mutex
	ok map[string]bool
}

func (a *approvals) set(id string, v bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ok == nil {
		a.ok = map[string]bool{}
	}
	a.ok[id] = v
}

func (a *approvals) check(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ok[id]
}

func acquireRelease(t *testing.T, m *Manager, id string) {
	t.Helper()
	h, err := m.Acquire(context.Background(), id, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
}

func TestIdleCloseSkipsNotCaughtUp(t *testing.T) {
	f := newFake()
	var a approvals
	const idleTO = 40 * time.Millisecond
	m, dir := newMgr(t, f, Options{IdleTimeout: idleTO, CanIdleClose: a.check})
	acquireRelease(t, m, "a")
	time.Sleep(8 * idleTO)
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("closed while CanIdleClose said false")
	}
	if m.OpenCount() != 1 {
		t.Fatalf("OpenCount = %d", m.OpenCount())
	}
	a.set("a", true)
	start := time.Now()
	eventually(t, "idle close", func() bool { _, c := f.counts(dbPath(dir, "a")); return c == 1 })
	if d := time.Since(start); d > 2*idleTO+100*time.Millisecond {
		t.Fatalf("closed %v after approval", d)
	}
}

func TestIdleCloseSkipDoesNotBlockOthers(t *testing.T) {
	f := newFake()
	var a approvals
	m, dir := newMgr(t, f, Options{IdleTimeout: 40 * time.Millisecond, CanIdleClose: a.check})
	acquireRelease(t, m, "a")
	time.Sleep(5 * time.Millisecond)
	acquireRelease(t, m, "b")
	a.set("b", true)
	eventually(t, "b closed", func() bool { _, c := f.counts(dbPath(dir, "b")); return c == 1 })
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("a closed without approval")
	}
}

func TestIdleCloseSkippedEntryReacquired(t *testing.T) {
	f := newFake()
	var a approvals
	m, dir := newMgr(t, f, Options{IdleTimeout: 20 * time.Millisecond, CanIdleClose: a.check})
	acquireRelease(t, m, "a")
	time.Sleep(100 * time.Millisecond)
	h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a.set("a", true)
	time.Sleep(100 * time.Millisecond)
	if _, c := f.counts(dbPath(dir, "a")); c != 0 {
		t.Fatal("referenced db closed by idle")
	}
	h.Release()
	eventually(t, "idle close", func() bool { _, c := f.counts(dbPath(dir, "a")); return c == 1 })
	f.checkFaults(t)
}

func TestEvictionIgnoresCaughtUp(t *testing.T) {
	f := newFake()
	var a approvals
	m, dir := newMgr(t, f, Options{IdleTimeout: time.Hour, MaxOpen: 1, CanIdleClose: a.check})
	acquireRelease(t, m, "a")
	acquireRelease(t, m, "b")
	if _, c := f.counts(dbPath(dir, "a")); c != 1 {
		t.Fatalf("a closes = %d, want 1", c)
	}
}

func TestShutdownIgnoresCaughtUp(t *testing.T) {
	f := newFake()
	var a approvals
	m := New(f, t.TempDir(), Options{IdleTimeout: time.Hour, CanIdleClose: a.check})
	acquireRelease(t, m, "a")
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for p, c := range f.closes {
		if c != 1 {
			t.Fatalf("%s closes = %d", p, c)
		}
	}
	if len(f.closes) != 1 {
		t.Fatalf("closes = %v", f.closes)
	}
}

func TestPrepareRefusal(t *testing.T) {
	f := newFake()
	refuse := errors.New("refused")
	var refusing atomic.Bool
	refusing.Store(true)
	var opened atomic.Int32
	m, dir := newMgr(t, f, Options{
		IdleTimeout: time.Hour,
		Prepare: func(_ context.Context, id string) error {
			if refusing.Load() {
				return refuse
			}
			return nil
		},
		OnOpen: func(string, engine.DB) { opened.Add(1) },
	})
	ctx := context.Background()
	if _, err := m.Acquire(ctx, "a", engine.OpenOptions{}); !errors.Is(err, refuse) {
		t.Fatalf("got %v, want the Prepare error", err)
	}
	if opens, _ := f.counts(dbPath(dir, "a")); opens != 0 || opened.Load() != 0 {
		t.Fatalf("opened %d times, OnOpen %d", opens, opened.Load())
	}
	if _, err := os.Stat(filepath.Join(dir, "dbs", "a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("directory created on refusal: %v", err)
	}
	if n := m.OpenCount(); n != 0 {
		t.Fatalf("OpenCount = %d", n)
	}
	refusing.Store(false)
	h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	f.checkFaults(t)
}

func TestOnUseSkipsInternalOpens(t *testing.T) {
	f := newFake()
	l := &eventLog{}
	m, _ := newMgr(t, f, Options{IdleTimeout: time.Hour, OnUse: func(id string) { l.add("use:" + id) }})
	ctx := context.Background()
	// An internal open and close alone are not a use.
	h, err := m.AcquireInternal(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	if err := m.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if got := l.get(); len(got) != 0 {
		t.Fatalf("internal open and close: %v", got)
	}
	// A client acquire of an internally opened database makes its close a use.
	h, err = m.AcquireInternal(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h2, err := m.Acquire(ctx, "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h2.Release()
	h.Release()
	if got := l.get(); len(got) != 0 {
		t.Fatalf("before close: %v", got)
	}
	if err := m.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if got := l.get(); !slices.Equal(got, []string{"use:a"}) {
		t.Fatalf("after close: %v", got)
	}
	// A client open is a use, and so is its close.
	h, err = m.Acquire(ctx, "b", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	if err := m.Remove("b"); err != nil {
		t.Fatal(err)
	}
	if got := l.get(); !slices.Equal(got, []string{"use:a", "use:b", "use:b"}) {
		t.Fatalf("client open and close: %v", got)
	}
	f.checkFaults(t)
}
