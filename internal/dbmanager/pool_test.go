package dbmanager

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

type intSink struct{ v int64 }

func (s *intSink) Begin([]engine.Col) error { return nil }
func (s *intSink) Row(row []engine.Value) error {
	if len(row) > 0 {
		s.v = row[0].Int
	}
	return nil
}

func newPoolManager(t *testing.T, o Options) *Manager {
	t.Helper()
	m := New(enginetest.Engine(t), t.TempDir(), o)
	t.Cleanup(func() { m.Close() })
	return m
}

func acquire(t *testing.T, m *Manager) *Handle {
	t.Helper()
	h, err := m.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func connectT(t *testing.T, h *Handle) engine.Conn {
	t.Helper()
	c, err := h.Connect()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func execT(t *testing.T, c engine.Conn, sql string) {
	t.Helper()
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql}, &intSink{}); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func queryInt(t *testing.T, c engine.Conn, sql string) int64 {
	t.Helper()
	s := &intSink{}
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, s); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return s.v
}

func poolLen(e *entry) int {
	e.poolMu.Lock()
	defer e.poolMu.Unlock()
	return len(e.pool)
}

func closeT(t *testing.T, c engine.Conn) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPoolReusesConnection(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	defer h.Release()
	c := connectT(t, h)
	execT(t, c, "PRAGMA foreign_keys = 1")
	closeT(t, c)
	if n := poolLen(h.e); n != 1 {
		t.Fatalf("pool length = %d, want 1", n)
	}
	c = connectT(t, h)
	defer c.Close()
	if v := queryInt(t, c, "PRAGMA foreign_keys"); v != 1 {
		t.Fatalf("foreign_keys = %d, want 1 (same connection)", v)
	}
	// Close and Discard after Close are no-ops.
	closeT(t, c)
	closeT(t, c)
	if err := c.(engine.Discarder).Discard(); err != nil {
		t.Fatal(err)
	}
	if n := poolLen(h.e); n != 1 {
		t.Fatalf("pool length = %d, want 1", n)
	}
}

func TestPoolResetsLastInsertRowid(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	defer h.Release()
	c := connectT(t, h)
	execT(t, c, "CREATE TABLE t(x)")
	execT(t, c, "INSERT INTO t VALUES (1)")
	closeT(t, c)
	if n := poolLen(h.e); n != 1 {
		t.Fatalf("pool length = %d, want 1", n)
	}
	c = connectT(t, h)
	defer c.Close()
	if n := poolLen(h.e); n != 0 {
		t.Fatalf("pool length = %d, want 0 (pooled conn reused)", n)
	}
	if v := queryInt(t, c, "SELECT last_insert_rowid()"); v != 0 {
		t.Fatalf("last_insert_rowid() = %d, want 0", v)
	}
}

func TestPoolSkipsOpenTransaction(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	defer h.Release()
	c := connectT(t, h)
	execT(t, c, "CREATE TABLE t(x)")
	execT(t, c, "BEGIN")
	execT(t, c, "INSERT INTO t VALUES (1)")
	closeT(t, c)
	if n := poolLen(h.e); n != 0 {
		t.Fatalf("pool length = %d, want 0", n)
	}
	c = connectT(t, h)
	defer c.Close()
	if v := queryInt(t, c, "SELECT count(*) FROM t"); v != 0 {
		t.Fatalf("count = %d, want 0", v)
	}
}

func TestPoolDiscard(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	defer h.Release()
	c := connectT(t, h)
	d, ok := c.(engine.Discarder)
	if !ok {
		t.Fatal("connection does not implement engine.Discarder")
	}
	if err := d.Discard(); err != nil {
		t.Fatal(err)
	}
	if n := poolLen(h.e); n != 0 {
		t.Fatalf("pool length = %d, want 0", n)
	}
	closeT(t, c)
	if n := poolLen(h.e); n != 0 {
		t.Fatalf("pool length after Close = %d, want 0", n)
	}
}

func fillPool(t *testing.T, h *Handle, n int) {
	t.Helper()
	conns := make([]engine.Conn, n)
	for i := range conns {
		conns[i] = connectT(t, h)
	}
	for _, c := range conns {
		closeT(t, c)
	}
}

func TestPoolBounded(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	defer h.Release()
	fillPool(t, h, 10)
	if n := poolLen(h.e); n != connPoolSize {
		t.Fatalf("pool length = %d, want %d", n, connPoolSize)
	}
}

func TestPoolShrinksOnRelease(t *testing.T) {
	m := newPoolManager(t, Options{})
	h1 := acquire(t, m)
	h2 := acquire(t, m)
	fillPool(t, h1, connPoolSize)
	e := h1.e
	h1.Release()
	if n := poolLen(e); n != connPoolSize {
		t.Fatalf("pool length with a handle left = %d, want %d", n, connPoolSize)
	}
	h2.Release()
	if n := poolLen(e); n != 1 {
		t.Fatalf("pool length = %d, want 1", n)
	}
}

func TestPoolEmptiedBeforeClose(t *testing.T) {
	var m *Manager
	called := false
	m = newPoolManager(t, Options{BeforeClose: func(id string, _ engine.DB) {
		called = true
		m.mu.Lock()
		e := m.entries[id]
		m.mu.Unlock()
		e.poolMu.Lock()
		defer e.poolMu.Unlock()
		if len(e.pool) != 0 || !e.poolClosed {
			t.Errorf("before close: pool length = %d, poolClosed = %v", len(e.pool), e.poolClosed)
		}
	}})
	h := acquire(t, m)
	fillPool(t, h, 3)
	h.Release()
	if err := m.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("BeforeClose not called")
	}
}

// blockConn is a pooled connection whose Close waits for release.
type blockConn struct {
	engine.Conn
	entered chan struct{}
	release chan struct{}
}

func (c *blockConn) Close() error {
	close(c.entered)
	<-c.release
	return nil
}

func TestPoolShrinkFinishesBeforeClose(t *testing.T) {
	var before atomic.Bool
	m := newPoolManager(t, Options{BeforeClose: func(string, engine.DB) { before.Store(true) }})
	h := acquire(t, m)
	closeT(t, connectT(t, h))
	bc := &blockConn{entered: make(chan struct{}), release: make(chan struct{})}
	h.e.poolMu.Lock()
	h.e.pool = append(h.e.pool, bc)
	h.e.poolMu.Unlock()

	released := make(chan struct{})
	go func() { h.Release(); close(released) }()
	<-bc.entered
	removed := make(chan struct{})
	go func() { m.Remove("a"); close(removed) }()
	time.Sleep(50 * time.Millisecond)
	if before.Load() {
		t.Fatal("BeforeClose ran while a shrunk connection was still closing")
	}
	close(bc.release)
	<-released
	<-removed
	if !before.Load() {
		t.Fatal("BeforeClose not called")
	}
}

func TestPooledConnUnusableAfterClose(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	defer h.Release()
	for _, end := range []func(engine.Conn) error{
		func(c engine.Conn) error { return c.Close() },
		func(c engine.Conn) error { return c.(engine.Discarder).Discard() },
	} {
		c := connectT(t, h)
		if err := end(c); err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		var ee *engine.Error
		if _, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT 1"}, &intSink{}); !errors.As(err, &ee) || ee.Code != "SQLITE_MISUSE" {
			t.Fatalf("Execute after close: %v", err)
		}
		if _, err := c.ExecuteSequence(ctx, "SELECT 1", nil); !errors.As(err, &ee) || ee.Code != "SQLITE_MISUSE" {
			t.Fatalf("ExecuteSequence after close: %v", err)
		}
		if _, err := c.Describe(ctx, "SELECT 1"); !errors.As(err, &ee) || ee.Code != "SQLITE_MISUSE" {
			t.Fatalf("Describe after close: %v", err)
		}
		if !c.IsAutocommit() {
			t.Fatal("IsAutocommit after close = false")
		}
		c.SetBusyTimeout(time.Second)
	}
}

func TestPoolChurn(t *testing.T) {
	m := New(enginetest.Engine(t), t.TempDir(), Options{})
	ctx := context.Background()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var errs atomic.Int64
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				h, err := m.Acquire(ctx, "a", engine.OpenOptions{})
				if err != nil {
					continue
				}
				var conns []engine.Conn
				for range 3 {
					c, err := h.Connect()
					if err != nil {
						errs.Add(1)
						continue
					}
					if _, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT 1", WantRows: true}, &intSink{}); err != nil {
						errs.Add(1)
					}
					conns = append(conns, c)
				}
				for _, c := range conns {
					c.Close()
				}
				h.Release()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				m.Remove("a")
			}
		}
	}()
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()
	if n := errs.Load(); n != 0 {
		t.Fatalf("%d connect/execute errors", n)
	}
	m.mu.Lock()
	var es []*entry
	for _, e := range m.entries {
		es = append(es, e)
	}
	m.mu.Unlock()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		if n := poolLen(e); n != 0 {
			t.Fatalf("pool length after Close = %d", n)
		}
	}
}

func setPoolIdleTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	old := poolIdleTimeout
	poolIdleTimeout = d
	t.Cleanup(func() { poolIdleTimeout = old })
}

func TestPoolIdleTrim(t *testing.T) {
	setPoolIdleTimeout(t, 50*time.Millisecond)
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	e := h.e
	closeT(t, connectT(t, h))
	h.Release()
	if n := poolLen(e); n != 1 {
		t.Fatalf("pool length after release = %d, want 1", n)
	}
	time.Sleep(200 * time.Millisecond)
	if n := poolLen(e); n != 0 {
		t.Fatalf("pool length after idle timeout = %d, want 0", n)
	}
	if ids := m.OpenIDs(); len(ids) != 1 || ids[0] != "a" {
		t.Fatalf("OpenIDs = %v, want [a]", ids)
	}
	h = acquire(t, m)
	defer h.Release()
	c := connectT(t, h)
	defer c.Close()
	if v := queryInt(t, c, "SELECT 1"); v != 1 {
		t.Fatalf("SELECT 1 = %d", v)
	}
}

func TestPoolIdleTrimCancelledByUse(t *testing.T) {
	setPoolIdleTimeout(t, 50*time.Millisecond)
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	e := h.e
	closeT(t, connectT(t, h))
	h.Release()
	if n := poolLen(e); n != 1 {
		t.Fatalf("pool length after release = %d, want 1", n)
	}
	time.Sleep(10 * time.Millisecond)
	h = acquire(t, m)
	time.Sleep(150 * time.Millisecond)
	if n := poolLen(e); n != 1 {
		t.Fatalf("pool length while referenced = %d, want 1", n)
	}
	c := connectT(t, h)
	if v := queryInt(t, c, "SELECT 1"); v != 1 {
		t.Fatalf("SELECT 1 = %d", v)
	}
	closeT(t, c)
	if n := poolLen(e); n != 1 {
		t.Fatalf("pool length after conn close = %d, want 1", n)
	}
	h.Release()
}

func TestPoolIdleTrimVsClose(t *testing.T) {
	setPoolIdleTimeout(t, time.Millisecond)
	var m *Manager
	var calls atomic.Int64
	m = newPoolManager(t, Options{BeforeClose: func(id string, _ engine.DB) {
		calls.Add(1)
		m.mu.Lock()
		e := m.entries[id]
		m.mu.Unlock()
		e.poolMu.Lock()
		defer e.poolMu.Unlock()
		if len(e.pool) != 0 {
			t.Errorf("before close: pool length = %d", len(e.pool))
		}
	}})
	for i := range 20 {
		h := acquire(t, m)
		fillPool(t, h, 2)
		h.Release()
		time.Sleep(time.Duration(i%3) * 500 * time.Microsecond)
		if err := m.Remove("a"); err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.Load(); n != 20 {
		t.Fatalf("BeforeClose calls = %d, want 20", n)
	}
}

// memConn records ReleaseMemory calls.
type memConn struct {
	engine.Conn
	released atomic.Int64
}

func (c *memConn) ReleaseMemory() { c.released.Add(1) }

func TestPoolShrinkReleasesMemory(t *testing.T) {
	m := newPoolManager(t, Options{})
	h := acquire(t, m)
	e := h.e
	mc := &memConn{Conn: connectT(t, h).(*pooledConn).conn}
	e.poolMu.Lock()
	e.pool = append(e.pool, mc)
	e.poolMu.Unlock()
	h.Release()
	if n := mc.released.Load(); n != 1 {
		t.Fatalf("ReleaseMemory calls = %d, want 1", n)
	}
}

func TestStats(t *testing.T) {
	m := newPoolManager(t, Options{IdleTimeout: time.Hour, MaxOpen: 1})
	acq := func(id string) *Handle {
		t.Helper()
		h, err := m.Acquire(context.Background(), id, engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	h := acq("a")
	c1, c2 := connectT(t, h), connectT(t, h)
	closeT(t, c1)
	closeT(t, c2)
	h.Release() // keeps one idle connection
	if got, want := m.Stats(), (Stats{Opens: 1, ConnsOpened: 2, Open: 1, IdleConns: 1}); got != want {
		t.Fatalf("after open: %+v, want %+v", got, want)
	}
	acq("b").Release() // evicts a at MaxOpen
	if got, want := m.Stats(), (Stats{Opens: 2, Closes: 1, Evictions: 1, ConnsOpened: 2, Open: 1}); got != want {
		t.Fatalf("after eviction: %+v, want %+v", got, want)
	}

	idle := newPoolManager(t, Options{IdleTimeout: 20 * time.Millisecond})
	h, err := idle.Acquire(context.Background(), "a", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	deadline := time.Now().Add(5 * time.Second)
	for idle.Stats().Closes == 0 {
		if time.Now().After(deadline) {
			t.Fatal("database not closed when idle")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got, want := idle.Stats(), (Stats{Opens: 1, Closes: 1}); got != want {
		t.Fatalf("after idle close: %+v, want %+v", got, want)
	}
}
