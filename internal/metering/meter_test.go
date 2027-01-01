package metering

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

type recSink struct {
	mu      sync.Mutex
	recs    []Record
	started chan struct{} // closed on first Publish, if non-nil
	block   chan struct{} // Publish waits on it, if non-nil
	once    sync.Once
}

func (s *recSink) Publish(ctx context.Context, recs []Record) error {
	if s.started != nil {
		s.once.Do(func() { close(s.started) })
	}
	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
		}
	}
	s.mu.Lock()
	s.recs = append(s.recs, recs...)
	s.mu.Unlock()
	return nil
}

func (s *recSink) all() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Record(nil), s.recs...)
}

var errInjected = errors.New("injected")

// countingStore wraps the real store, counts calls, and can inject errors.
type countingStore struct {
	s                   *meta.Store
	calls               atomic.Int64
	failApply, failGetD atomic.Bool
	// If set, ApplyUsage signals applying and waits on release before committing.
	applying, release chan struct{}
	// If set, called after ApplyUsage commits.
	afterApply func()
	// If set, called at GetDatabase entry, at GetUsage entry, and after
	// GetUsage has read the store but before it returns.
	beforeGetD, beforeGetU, afterGetU func(id string)
}

func (c *countingStore) GetDatabase(ctx context.Context, id string) (meta.Database, error) {
	c.calls.Add(1)
	if c.beforeGetD != nil {
		c.beforeGetD(id)
	}
	if c.failGetD.Load() {
		return meta.Database{}, errInjected
	}
	return c.s.GetDatabase(ctx, id)
}

func (c *countingStore) GetUsage(ctx context.Context, id, month string) (meta.Usage, error) {
	c.calls.Add(1)
	if c.beforeGetU != nil {
		c.beforeGetU(id)
	}
	u, err := c.s.GetUsage(ctx, id, month)
	if c.afterGetU != nil {
		c.afterGetU(id)
	}
	return u, err
}

// gate blocks the first call to wait until release is closed.
type gate struct {
	entered, release chan struct{}
	once             sync.Once
}

func newGate() *gate {
	return &gate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *gate) wait() {
	first := false
	g.once.Do(func() { first = true })
	if first {
		close(g.entered)
		<-g.release
	}
}

// waitFor fails the test if ch does not become ready within 5s.
func waitFor[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func (c *countingStore) ApplyUsage(ctx context.Context, d []meta.UsageDelta, now time.Time) error {
	c.calls.Add(1)
	if c.release != nil {
		close(c.applying)
		<-c.release
	}
	if c.failApply.Load() {
		return errInjected
	}
	if err := c.s.ApplyUsage(ctx, d, now); err != nil {
		return err
	}
	if c.afterApply != nil {
		c.afterApply()
	}
	return nil
}

type env struct {
	store *meta.Store
	cs    *countingStore
	sink  *recSink
	clock *fakeClock
	m     *Meter
}

var jan = time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)

func newEnv(t *testing.T, sink *recSink) *env {
	t.Helper()
	s, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if sink == nil {
		sink = &recSink{}
	}
	e := &env{store: s, cs: &countingStore{s: s}, sink: sink, clock: &fakeClock{t: jan}}
	e.m = newMeter(e.cs, sink, Options{Now: e.clock.Now})
	return e
}

func (e *env) mkDB(t *testing.T, id, tenant string, readQ, writeQ int64) {
	t.Helper()
	ctx := context.Background()
	if err := e.store.CreateDatabase(ctx, meta.Database{ID: id, TenantID: tenant, CreatedAt: time.UnixMilli(1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.UpdateLimits(ctx, id, meta.Limits{RowsReadQuota: &readQ, RowsWrittenQuota: &writeQ}, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func (e *env) usage(t *testing.T, id, month string) meta.Usage {
	t.Helper()
	u, err := e.store.GetUsage(context.Background(), id, month)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func (e *env) status(t *testing.T, id string) Status {
	t.Helper()
	st, err := e.m.Status(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func sumDeltas(recs []Record) (r, w uint64) {
	for _, x := range recs {
		r += x.RowsReadDelta
		w += x.RowsWrittenDelta
	}
	return
}

func TestConcurrentRecordIsExact(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()

	stop := make(chan struct{})
	flusherDone := make(chan struct{})
	go func() {
		defer close(flusherDone)
		tk := time.NewTicker(time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				if err := e.m.Flush(ctx); err != nil {
					t.Error(err)
					return
				}
			}
		}
	}()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10000 {
				e.m.Record("a", 1, 1)
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-flusherDone
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	u := e.usage(t, "a", "2027-01")
	if u.RowsRead != 80000 || u.RowsWritten != 80000 || u.QuotaRowsRead != 80000 || u.QuotaRowsWritten != 80000 {
		t.Fatalf("store: %+v", u)
	}
	recs := e.sink.all()
	if r, w := sumDeltas(recs); r != 80000 || w != 80000 {
		t.Fatalf("sink deltas %d/%d", r, w)
	}
	last := recs[len(recs)-1]
	if last.RowsRead != 80000 || last.RowsWritten != 80000 || last.TenantID != "t1" {
		t.Fatalf("last record %+v", last)
	}
}

func TestStoreFailureKeepsBatch(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()
	e.m.Record("a", 5, 3)
	e.m.MarkActive("a")
	e.cs.failApply.Store(true)
	if err := e.m.Flush(ctx); !errors.Is(err, errInjected) {
		t.Fatalf("want injected error, got %v", err)
	}
	if n := len(e.sink.all()); n != 0 {
		t.Fatalf("sink got %d records after store failure", n)
	}
	e.m.Record("a", 1, 1)
	e.cs.failApply.Store(false)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	u := e.usage(t, "a", "2027-01")
	if u.RowsRead != 6 || u.RowsWritten != 4 || !u.Active {
		t.Fatalf("store: %+v", u)
	}
	recs := e.sink.all()
	if len(recs) != 1 || recs[0].RowsReadDelta != 6 || recs[0].RowsWrittenDelta != 4 || !recs[0].Active {
		t.Fatalf("sink: %+v", recs)
	}
}

func TestStoreFailureStatusStillCounts(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	e.status(t, "a")
	e.m.Record("a", 0, 10)
	e.cs.failApply.Store(true)
	if err := e.m.Flush(context.Background()); err == nil {
		t.Fatal("want error")
	}
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("merged-back batch must still count toward the quota")
	}
}

func TestMonthBoundary(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	e.clock.Set(time.Date(2027, 1, 31, 23, 59, 59, 900_000_000, time.UTC))
	e.m.Record("a", 1, 2)
	e.clock.Set(time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC))
	e.m.Record("a", 10, 20)
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 1 || u.RowsWritten != 2 {
		t.Fatalf("jan: %+v", u)
	}
	if u := e.usage(t, "a", "2027-02"); u.RowsRead != 10 || u.RowsWritten != 20 {
		t.Fatalf("feb: %+v", u)
	}
}

func TestMonthUsesUTC(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	// 2027-02-01T01:00 in UTC+2 is still January in UTC.
	e.clock.Set(time.Date(2027, 2, 1, 1, 0, 0, 0, time.FixedZone("x", 2*3600)))
	e.m.Record("a", 1, 1)
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 1 {
		t.Fatalf("jan: %+v", u)
	}
}

func TestWriteQuotaResetsWithMonth(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	if st := e.status(t, "a"); st.WriteBlocked || st.ReadBlocked {
		t.Fatalf("fresh: %+v", st)
	}
	e.m.Record("a", 0, 10)
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("pending 10 of 10 should block")
	}
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := e.status(t, "a"); !st.WriteBlocked || st.ReadBlocked {
		t.Fatalf("flushed 10 of 10: %+v", st)
	}
	e.clock.Set(time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC))
	if e.status(t, "a").WriteBlocked {
		t.Fatal("january usage must not block february")
	}
}

func TestFlushDoesNotDoubleOrDropCounts(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	e.status(t, "a") // warm cache before any usage
	e.m.Record("a", 0, 9)
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.status(t, "a").WriteBlocked {
		t.Fatal("9 of 10 must not block (flushed batch counted twice?)")
	}
	e.m.Record("a", 0, 1)
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("10 of 10 must block")
	}
}

func TestStatusCountsBatchDuringCommit(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	e.status(t, "a")
	e.m.Record("a", 0, 10)
	e.cs.applying, e.cs.release = make(chan struct{}), make(chan struct{})
	flushed := make(chan error, 1)
	go func() { flushed <- e.m.Flush(context.Background()) }()
	<-e.cs.applying
	if !e.status(t, "a").WriteBlocked {
		t.Error("batch being committed must count toward the quota")
	}
	close(e.cs.release)
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("10 of 10 after commit")
	}
}

func TestStatusLoadDoesNotWaitForFlush(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	e.mkDB(t, "b", "t1", 0, 0)
	e.m.Record("a", 0, 1)
	e.cs.applying, e.cs.release = make(chan struct{}), make(chan struct{})
	flushed := make(chan error, 1)
	go func() { flushed <- e.m.Flush(context.Background()) }()
	waitFor(t, e.cs.applying, "ApplyUsage")

	loaded := make(chan error, 1)
	go func() {
		_, err := e.m.Status(context.Background(), "b")
		loaded <- err
	}()
	timedOut := false
	select {
	case err := <-loaded:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(time.Second):
		timedOut = true
		t.Error("cold Status waited for the flush's store commit")
	}
	close(e.cs.release)
	if err := waitFor(t, flushed, "Flush"); err != nil {
		t.Fatal(err)
	}
	if timedOut {
		waitFor(t, loaded, "Status")
	}
}

// A cold load racing a commit must count every row exactly once. The load's
// store read happens (a) before the commit's ApplyUsage or (b) after it, but
// before commit has cleared inflight.
func TestStatusLoadRacingCommitIsExact(t *testing.T) {
	setup := func(t *testing.T) *env {
		e := newEnv(t, nil)
		e.mkDB(t, "a", "t1", 0, 10)
		e.m.Record("a", 0, 3)
		if err := e.m.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		e.m.Invalidate("a") // stored quota usage 3, not cached
		return e
	}
	statusAsync := func(e *env) <-chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := e.m.Status(context.Background(), "a")
			ch <- err
		}()
		return ch
	}
	flushAsync := func(e *env) <-chan error {
		ch := make(chan error, 1)
		go func() { ch <- e.m.Flush(context.Background()) }()
		return ch
	}
	onlyA := func(f func()) func(string) {
		return func(id string) {
			if id == "a" {
				f()
			}
		}
	}

	t.Run("read before apply", func(t *testing.T) {
		e := setup(t)
		g := newGate()
		e.cs.afterGetU = onlyA(g.wait) // the value is read at entry
		loaded := statusAsync(e)
		waitFor(t, g.entered, "GetUsage")
		e.m.Record("a", 0, 5)
		if err := waitFor(t, flushAsync(e), "Flush"); err != nil {
			t.Fatal(err)
		}
		close(g.release)
		if err := waitFor(t, loaded, "Status"); err != nil {
			t.Fatal(err)
		}
		e.m.Record("a", 0, 2)
		if !e.status(t, "a").WriteBlocked {
			t.Fatal("3 stored + 5 flushed during load + 2 pending of 10 must block")
		}
	})

	for _, tc := range []struct {
		name    string
		last    uint64
		blocked bool
	}{{"read after apply at quota", 2, true}, {"read after apply below quota", 1, false}} {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			readGate, applyGate := newGate(), newGate()
			readDone := make(chan struct{})
			var readOnce sync.Once
			e.cs.beforeGetU = onlyA(readGate.wait)
			e.cs.afterGetU = onlyA(func() { readOnce.Do(func() { close(readDone) }) })
			e.cs.afterApply = applyGate.wait

			loaded := statusAsync(e)
			waitFor(t, readGate.entered, "GetUsage")
			e.m.Record("a", 0, 5)
			flushed := flushAsync(e)
			waitFor(t, applyGate.entered, "ApplyUsage committed")
			close(readGate.release)
			waitFor(t, readDone, "GetUsage read")
			close(applyGate.release)
			if err := waitFor(t, flushed, "Flush"); err != nil {
				t.Fatal(err)
			}
			if err := waitFor(t, loaded, "Status"); err != nil {
				t.Fatal(err)
			}
			e.m.Record("a", 0, tc.last)
			if got := e.status(t, "a").WriteBlocked; got != tc.blocked {
				t.Fatalf("3+5+%d of 10: WriteBlocked = %v, want %v", tc.last, got, tc.blocked)
			}
		})
	}
}

func TestConcurrentStatusLoadsShareOneRead(t *testing.T) {
	const n = 20
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	started := make(chan struct{}, n)
	var getD atomic.Int64
	e.cs.beforeGetD = func(id string) {
		if id != "a" {
			return
		}
		if getD.Add(1) == 1 {
			for range n {
				<-started
			}
		}
	}
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			started <- struct{}{}
			if _, err := e.m.Status(context.Background(), "a"); err != nil {
				t.Error(err)
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	waitFor(t, done, "Status calls")
	if c := getD.Load(); c != 1 {
		t.Fatalf("GetDatabase called %d times, want 1", c)
	}
}

func TestInvalidateDuringSharedLoad(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	g := newGate()
	// Block after the limits have been read, so the first read is stale.
	e.cs.beforeGetU = func(id string) {
		if id == "a" {
			g.wait()
		}
	}
	first := make(chan error, 1)
	go func() {
		_, err := e.m.Status(context.Background(), "a")
		first <- err
	}()
	waitFor(t, g.entered, "GetUsage")

	e.m.Invalidate("a")
	q := int64(5)
	if _, err := e.store.UpdateLimits(context.Background(), "a", meta.Limits{RowsWrittenQuota: &q}, time.Now()); err != nil {
		t.Fatal(err)
	}
	e.m.Record("a", 0, 5)
	type result struct {
		st  Status
		err error
	}
	second := make(chan result, 1)
	go func() {
		st, err := e.m.Status(context.Background(), "a")
		second <- result{st, err}
	}()
	close(g.release)
	if err := waitFor(t, first, "first Status"); err != nil {
		t.Fatal(err)
	}
	r := waitFor(t, second, "second Status")
	if r.err != nil {
		t.Fatal(r.err)
	}
	if !r.st.WriteBlocked {
		t.Fatal("Status started after Invalidate must see the new quota (5 of 5)")
	}
}

func TestColdLoadAfterFlush(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	e.m.Record("a", 0, 6)
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.m.Record("a", 0, 3)
	if e.status(t, "a").WriteBlocked {
		t.Fatal("6 flushed + 3 pending of 10 must not block")
	}
	e.m.Record("a", 0, 1)
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("10 of 10 must block")
	}
}

func TestReadQuota(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 100, 0)
	e.mkDB(t, "b", "t1", 0, 0)
	e.m.Record("a", 99, 1000)
	e.m.Record("b", 1_000_000, 1_000_000)
	if st := e.status(t, "a"); st.ReadBlocked || st.WriteBlocked {
		t.Fatalf("99 of 100: %+v", st)
	}
	e.m.Record("a", 1, 0)
	if st := e.status(t, "a"); !st.ReadBlocked || st.WriteBlocked {
		t.Fatalf("100 of 100: %+v", st)
	}
	if st := e.status(t, "b"); st.ReadBlocked || st.WriteBlocked {
		t.Fatalf("quota 0 means unlimited: %+v", st)
	}
}

func TestInvalidatePicksUpNewQuota(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	e.m.Record("a", 0, 5)
	if e.status(t, "a").WriteBlocked {
		t.Fatal("5 of 10")
	}
	q := int64(5)
	if _, err := e.store.UpdateLimits(context.Background(), "a", meta.Limits{RowsWrittenQuota: &q}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if e.status(t, "a").WriteBlocked {
		t.Fatal("cached quota should still be 10")
	}
	e.m.Invalidate("a")
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("5 of 5 after invalidate")
	}
}

func TestInvalidateAfterQuotaReset(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 10)
	ctx := context.Background()
	e.m.Record("a", 0, 10)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if !e.status(t, "a").WriteBlocked {
		t.Fatal("10 of 10")
	}
	if err := e.store.ResetQuotaUsage(ctx, "a", "2027-01"); err != nil {
		t.Fatal(err)
	}
	e.m.Invalidate("a")
	if e.status(t, "a").WriteBlocked {
		t.Fatal("reset quota usage should unblock")
	}
}

func TestStatusMissingDatabase(t *testing.T) {
	e := newEnv(t, nil)
	st, err := e.m.Status(context.Background(), "ghost")
	if err != nil || st != (Status{}) {
		t.Fatalf("got %+v, %v", st, err)
	}
	e.mkDB(t, "gone", "t1", 1, 1)
	if err := e.store.DeleteDatabase(context.Background(), "gone", time.UnixMilli(2)); err != nil {
		t.Fatal(err)
	}
	e.m.Record("gone", 5, 5)
	st, err = e.m.Status(context.Background(), "gone")
	if err != nil || st != (Status{}) {
		t.Fatalf("deleted: got %+v, %v", st, err)
	}
}

func TestStatusLoadError(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	e.cs.failGetD.Store(true)
	if _, err := e.m.Status(context.Background(), "a"); !errors.Is(err, errInjected) {
		t.Fatalf("want injected error, got %v", err)
	}
	e.cs.failGetD.Store(false)
	if _, err := e.m.Status(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
}

func TestSlowSinkDoesNotBlockHotPath(t *testing.T) {
	sink := &recSink{started: make(chan struct{}), block: make(chan struct{})}
	e := newEnv(t, sink)
	e.mkDB(t, "a", "t1", 0, 0)
	e.mkDB(t, "b", "t1", 0, 0)
	e.status(t, "a")
	e.m.Record("a", 1, 1)

	flushed := make(chan error, 1)
	go func() { flushed <- e.m.Flush(context.Background()) }()
	select {
	case <-sink.started:
	case <-time.After(5 * time.Second):
		t.Fatal("publish never started")
	}

	start := time.Now()
	e.m.Record("a", 1, 1)
	e.m.MarkActive("a")
	if d := time.Since(start); d > 10*time.Millisecond {
		t.Fatalf("Record took %v while publishing", d)
	}
	start = time.Now()
	e.status(t, "a")
	if d := time.Since(start); d > 10*time.Millisecond {
		t.Fatalf("warm Status took %v while publishing", d)
	}
	// A cold load reads the store but must not wait for the sink.
	start = time.Now()
	e.status(t, "b")
	if d := time.Since(start); d > time.Second {
		t.Fatalf("cold Status took %v while publishing", d)
	}

	close(sink.block)
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 2 || !u.Active {
		t.Fatalf("store: %+v", u)
	}
}

func TestPublishTimeout(t *testing.T) {
	// The sink never unblocks; Flush must return once publishTimeout expires,
	// even though the caller's ctx has no deadline.
	old := publishTimeout
	publishTimeout = 50 * time.Millisecond
	t.Cleanup(func() { publishTimeout = old })
	sink := &recSink{block: make(chan struct{})}
	e := newEnv(t, sink)
	e.mkDB(t, "a", "t1", 0, 0)
	e.m.Record("a", 1, 1)
	start := time.Now()
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatalf("sink errors must not be returned: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Flush took %v, want about publishTimeout", d)
	}
}

func TestPublishHonoursCallerDeadline(t *testing.T) {
	// The default publishTimeout is far longer than the caller's deadline.
	sink := &recSink{block: make(chan struct{})}
	e := newEnv(t, sink)
	e.mkDB(t, "a", "t1", 0, 0)
	e.m.Record("a", 1, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := e.m.Flush(ctx); err != nil {
		t.Fatalf("sink errors must not be returned: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Flush took %v, want about the caller's deadline", d)
	}
}

func TestCloseFlushesAndDropsLaterRecords(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()
	e.m.Record("a", 3, 4)
	if err := e.m.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 3 || u.RowsWritten != 4 {
		t.Fatalf("after close: %+v", u)
	}
	e.m.Record("a", 100, 100)
	e.m.MarkActive("a")
	if err := e.m.Close(ctx); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 3 || u.Active {
		t.Fatalf("record after close was kept: %+v", u)
	}
}

func TestWarmPathDoesNotHitStore(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 10, 10)
	e.status(t, "a")
	before := e.cs.calls.Load()
	for range 100 {
		e.m.Record("a", 1, 0)
		e.m.MarkActive("a")
		e.status(t, "a")
	}
	// Record and MarkActive on a database never seen by Status.
	e.m.Record("other", 1, 1)
	e.m.MarkActive("other")
	if n := e.cs.calls.Load() - before; n != 0 {
		t.Fatalf("hot path made %d store calls", n)
	}
	// Flushing a warm entry must not reload it.
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	before = e.cs.calls.Load()
	e.status(t, "a")
	if n := e.cs.calls.Load() - before; n != 0 {
		t.Fatalf("Status after flush made %d store calls", n)
	}
}

func TestRecordWithoutStatusLooksUpTenant(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	e.mkDB(t, "gone", "t2", 0, 0)
	ctx := context.Background()
	if err := e.store.DeleteDatabase(ctx, "gone", time.UnixMilli(2)); err != nil {
		t.Fatal(err)
	}
	e.m.Record("a", 1, 2)
	e.m.Record("gone", 3, 4)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 1 || u.TenantID != "t1" {
		t.Fatalf("a: %+v", u)
	}
	got := map[string]Record{}
	for _, r := range e.sink.all() {
		got[r.DatabaseID] = r
	}
	if got["a"].TenantID != "t1" || got["a"].RowsWrittenDelta != 2 {
		t.Fatalf("a record: %+v", got["a"])
	}
	if g := got["gone"]; g.TenantID != "" || g.RowsReadDelta != 3 || g.RowsWritten != 4 {
		t.Fatalf("gone record: %+v", g)
	}
}

func TestTenantLookupErrorKeepsBatch(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()
	e.m.Record("a", 1, 1)
	e.cs.failGetD.Store(true)
	if err := e.m.Flush(ctx); !errors.Is(err, errInjected) {
		t.Fatalf("want injected error, got %v", err)
	}
	e.cs.failGetD.Store(false)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if u := e.usage(t, "a", "2027-01"); u.RowsRead != 1 || u.TenantID != "t1" {
		t.Fatalf("store: %+v", u)
	}
}

func TestSinkRecordFields(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()
	if err := e.store.SetStorage(ctx, "a", 4096, time.UnixMilli(3)); err != nil {
		t.Fatal(err)
	}
	e.m.Record("a", 10, 1)
	e.m.MarkActive("a")
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	e.clock.Set(jan.Add(time.Minute))
	e.m.Record("a", 5, 2)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	recs := e.sink.all()
	if len(recs) != 2 {
		t.Fatalf("want 2 records, got %+v", recs)
	}
	want := Record{DatabaseID: "a", TenantID: "t1", Month: "2027-01",
		RowsReadDelta: 5, RowsWrittenDelta: 2, RowsRead: 15, RowsWritten: 3,
		Active: true, StorageBytes: 4096, Time: jan.Add(time.Minute)}
	if recs[1] != want {
		t.Fatalf("got  %+v\nwant %+v", recs[1], want)
	}
	if recs[1].Time.Location() != time.UTC {
		t.Fatal("time not UTC")
	}
}

// ctxSink records the context error seen at publish time.
type ctxSink struct {
	recs   []Record
	ctxErr error
}

func (s *ctxSink) Publish(ctx context.Context, recs []Record) error {
	s.ctxErr = ctx.Err()
	s.recs = append(s.recs, recs...)
	return nil
}

// A flush context cancelled after the store committed must not drop the batch
// from the sink.
func TestFlushCancelledAfterCommitStillPublishes(t *testing.T) {
	e := newEnv(t, nil)
	sink := &ctxSink{}
	e.m = newMeter(e.cs, sink, Options{Now: e.clock.Now})
	e.mkDB(t, "a", "t1", 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.cs.afterApply = cancel
	e.m.Record("a", 3, 1)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sink.recs) != 1 || sink.recs[0].RowsRead != 3 || sink.recs[0].RowsWritten != 1 {
		t.Fatalf("records = %+v", sink.recs)
	}
	if sink.ctxErr != nil {
		t.Fatalf("publish ctx err = %v", sink.ctxErr)
	}
}

func TestEmptyFlushPublishesNothing(t *testing.T) {
	e := newEnv(t, nil)
	if err := e.m.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(e.sink.all()); n != 0 {
		t.Fatalf("got %d records", n)
	}
}

func TestSnapshot(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()
	e.m.Record("a", 10, 1)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	e.m.Record("a", 5, 2)
	e.m.MarkActive("a")
	u, err := e.m.Snapshot(ctx, "a", "2027-01")
	if err != nil {
		t.Fatal(err)
	}
	if u.RowsRead != 15 || u.RowsWritten != 3 || u.QuotaRowsRead != 15 || u.QuotaRowsWritten != 3 || !u.Active || u.TenantID != "t1" {
		t.Fatalf("snapshot: %+v", u)
	}
	u, err = e.m.Snapshot(ctx, "a", "2026-12")
	if err != nil || u.RowsRead != 0 || u.Active {
		t.Fatalf("other month: %+v, %v", u, err)
	}
}

func TestRunFlushesPeriodically(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	e.m.opts.FlushInterval = 5 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.m.Run(ctx); close(done) }()
	e.m.Record("a", 1, 1)
	deadline := time.Now().Add(5 * time.Second)
	for e.usage(t, "a", "2027-01").RowsRead != 1 {
		if time.Now().After(deadline) {
			t.Fatal("Run did not flush")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestNewWithNilSink(t *testing.T) {
	s, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	m := New(s, nil, Options{})
	if m.opts.FlushInterval != 30*time.Second {
		t.Fatalf("default interval %v", m.opts.FlushInterval)
	}
	m.Record("a", 1, 1)
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestMeterConcurrentDatabases(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	const dbs, rounds = 16, 1000
	ids := make([]string, dbs)
	for i := range ids {
		ids[i] = fmt.Sprintf("db%02d", i)
		e.mkDB(t, ids[i], "t1", 0, 0)
	}

	flusherDone := make(chan struct{})
	go func() {
		defer close(flusherDone)
		for range 50 {
			if err := e.m.Flush(ctx); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				e.m.Record(id, uint64(i+1), 1)
				if _, err := e.m.Status(ctx, id); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	<-flusherDone
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		u := e.usage(t, id, "2027-01")
		wantR := uint64(rounds * (i + 1))
		if u.RowsRead != wantR || u.RowsWritten != rounds || u.QuotaRowsRead != wantR || u.QuotaRowsWritten != rounds {
			t.Errorf("%s: %+v, want read %d written %d", id, u, wantR, rounds)
		}
	}
}

func TestStatusRowsLeft(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 100, 50)
	e.mkDB(t, "b", "t1", 0, 0)
	e.m.Record("a", 30, 50)
	e.m.Record("b", 30, 50)
	if st := e.status(t, "a"); st.ReadLeft != 70 || st.WriteLeft != 0 || !st.WriteBlocked {
		t.Fatalf("a: %+v, want ReadLeft 70 and writes blocked", st)
	}
	if st := e.status(t, "b"); st.ReadLeft != 0 || st.WriteLeft != 0 {
		t.Fatalf("no quota: %+v, want 0 left", st)
	}
}

type failSink struct{}

func (failSink) Publish(context.Context, []Record) error { return errInjected }

func TestMeterStats(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	ctx := context.Background()
	e.m.Record("a", 1, 1)
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := e.m.Stats(), (Stats{Flushes: 1}); got != want {
		t.Fatalf("after a flush: %+v, want %+v", got, want)
	}
	e.m.Record("a", 1, 1)
	e.cs.failApply.Store(true)
	if err := e.m.Flush(ctx); !errors.Is(err, errInjected) {
		t.Fatalf("want injected error, got %v", err)
	}
	e.cs.failApply.Store(false)
	if got, want := e.m.Stats(), (Stats{Flushes: 2, FlushFailures: 1}); got != want {
		t.Fatalf("after a failed flush: %+v, want %+v", got, want)
	}
	e.m.sink = failSink{}
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := e.m.Stats(), (Stats{Flushes: 3, FlushFailures: 1, PublishFailures: 1}); got != want {
		t.Fatalf("after a failed publish: %+v, want %+v", got, want)
	}
}

// A released database's usage is the new owner's; its status is empty, as
// for a missing database.
func TestStatusReleasedDatabase(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "rel", "t1", 1, 1)
	if err := e.store.SetState(context.Background(), "rel", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	st, err := e.m.Status(context.Background(), "rel")
	if err != nil || st != (Status{}) {
		t.Fatalf("got %+v, %v", st, err)
	}
}
