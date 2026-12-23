package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func TestDBLimiter(t *testing.T) {
	l := newDBLimiter(2)
	ctx := context.Background()
	r1, ok := l.acquire(ctx, "a", time.Second)
	if !ok {
		t.Fatal("first slot")
	}
	r2, ok := l.acquire(ctx, "a", time.Second)
	if !ok {
		t.Fatal("second slot")
	}
	start := time.Now()
	if _, ok := l.acquire(ctx, "a", 50*time.Millisecond); ok {
		t.Fatal("third slot granted")
	}
	if d := time.Since(start); d < 40*time.Millisecond || d > time.Second {
		t.Fatalf("waited %v", d)
	}
	rb, ok := l.acquire(ctx, "b", time.Second)
	if !ok {
		t.Fatal("other db blocked")
	}
	rb()
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, ok := l.acquire(cctx, "a", time.Second); ok {
		t.Fatal("canceled ctx granted")
	}
	got := make(chan bool)
	go func() {
		r, ok := l.acquire(ctx, "a", 5*time.Second)
		if ok {
			r()
		}
		got <- ok
	}()
	time.Sleep(20 * time.Millisecond)
	r1()
	if !<-got {
		t.Fatal("waiter not granted after release")
	}
	r2()
	r2() // idempotent
	l.mu.Lock()
	n := len(l.dbs)
	l.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d limiter entries left", n)
	}
}

func TestClientConcurrencyCap(t *testing.T) {
	f := newFixture(t)
	f.s.cfg.MaxConcurrentPerDB = 1
	f.s.limiter = newDBLimiter(1)
	f.s.slotWait = 50 * time.Millisecond
	f.createDB("abc")
	f.createDB("other")
	release, ok := f.s.limiter.acquire(context.Background(), "abc", time.Second)
	if !ok {
		t.Fatal("acquire")
	}
	rec := f.post("/db/abc/v3/pipeline", f.token("abc"))
	if rec.Code != 503 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var e map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e["error"] != "too many concurrent requests for this database" {
		t.Fatalf("body %s", rec.Body)
	}
	if rec := f.post("/db/other/v3/pipeline", f.token("other")); rec.Code != 200 {
		t.Fatalf("other db: status %d", rec.Code)
	}
	release()
	if rec := f.post("/db/abc/v3/pipeline", f.token("abc")); rec.Code != 200 {
		t.Fatalf("after release: status %d", rec.Code)
	}
}

func TestClientTenantConcurrencyCap(t *testing.T) {
	f := newFixture(t)
	f.s.tenants = newDBLimiter(2)
	f.s.slotWait = 50 * time.Millisecond
	f.createDB("a1")
	f.createDB("a2")
	if err := f.s.store.CreateDatabase(context.Background(), meta.Database{ID: "b1", TenantID: "t2", CreatedAt: time.Now(), MaxSizeBytes: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	tok := f.token("a1")
	var writers []*blockingWriter
	var done []chan struct{}
	for range 2 {
		pr, pw := newBlockingWriter()
		body := `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}}]}}`
		req := httptest.NewRequest("POST", "/db/a1/v3/cursor", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		d := make(chan struct{})
		go func() {
			f.s.ClientHandler().ServeHTTP(pw, req)
			close(d)
		}()
		<-pr.started
		writers = append(writers, pr)
		done = append(done, d)
	}
	rec := f.post("/db/a2/v3/pipeline", f.token("a2"))
	if rec.Code != 503 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var e map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e["error"] != "too many concurrent requests for this tenant" {
		t.Fatalf("body %s", rec.Body)
	}
	if rec := f.post("/db/b1/v3/pipeline", f.token("b1")); rec.Code != 200 {
		t.Fatalf("other tenant: status %d: %s", rec.Code, rec.Body)
	}
	for i, w := range writers {
		close(w.unblock)
		<-done[i]
	}
	if rec := f.post("/db/a2/v3/pipeline", f.token("a2")); rec.Code != 200 {
		t.Fatalf("after release: status %d", rec.Code)
	}
}

// TestClientHotDBLeavesTenantSlots checks that requests queued on a full
// database do not hold tenant slots while they wait.
func TestClientHotDBLeavesTenantSlots(t *testing.T) {
	f := newFixture(t)
	f.s.limiter = newDBLimiter(2)
	f.s.tenants = newDBLimiter(4)
	f.s.slotWait = 5 * time.Second
	f.createDB("a1")
	f.createDB("a2")
	tok := f.token("a1")
	var writers []*blockingWriter
	var done []chan struct{}
	for range 2 {
		pr, pw := newBlockingWriter()
		body := `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}}]}}`
		req := httptest.NewRequest("POST", "/db/a1/v3/cursor", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		d := make(chan struct{})
		go func() {
			f.s.ClientHandler().ServeHTTP(pw, req)
			close(d)
		}()
		<-pr.started
		writers = append(writers, pr)
		done = append(done, d)
	}
	waiters := make(chan int, 2)
	for range 2 {
		go func() { waiters <- f.post("/db/a1/v3/pipeline", tok).Code }()
	}
	for deadline := time.Now().Add(time.Second); ; {
		f.s.limiter.mu.Lock()
		refs := 0
		if d := f.s.limiter.dbs["a1"]; d != nil {
			refs = d.refs
		}
		f.s.limiter.mu.Unlock()
		if refs == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a1 has %d holders and waiters, want 4", refs)
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/db/a2/v3/pipeline", strings.NewReader(pipeline))
	req.Header.Set("Authorization", "Bearer "+f.token("a2"))
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("a2: status %d: %s", rec.Code, rec.Body)
	}
	for i, w := range writers {
		close(w.unblock)
		<-done[i]
	}
	for range 2 {
		if code := <-waiters; code != 200 {
			t.Fatalf("queued a1 request: status %d", code)
		}
	}
}

func TestTenantKey(t *testing.T) {
	if k := tenantKey(meta.Database{ID: "d", TenantID: "t"}); k != "t:t" {
		t.Fatalf("got %q", k)
	}
	if k := tenantKey(meta.Database{ID: "d"}); k != "d:d" {
		t.Fatalf("got %q", k)
	}
}

// TestClientSlotHeldForCursor checks that a streaming cursor response holds
// its slot until the handler returns.
func TestClientSlotHeldForCursor(t *testing.T) {
	f := newFixture(t)
	f.s.limiter = newDBLimiter(1)
	f.s.slotWait = 50 * time.Millisecond
	f.createDB("abc")
	tok := f.token("abc")
	pr, pw := newBlockingWriter()
	body := `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}}]}}`
	req := httptest.NewRequest("POST", "/db/abc/v3/cursor", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	done := make(chan struct{})
	go func() {
		f.s.ClientHandler().ServeHTTP(pw, req)
		close(done)
	}()
	<-pr.started
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 503 {
		t.Fatalf("status %d while cursor in flight", rec.Code)
	}
	close(pr.unblock)
	<-done
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 200 {
		t.Fatalf("status %d after cursor", rec.Code)
	}
}

type blockingWriter struct {
	*httptest.ResponseRecorder
	started chan struct{}
	unblock chan struct{}
	once    bool
}

func newBlockingWriter() (*blockingWriter, *blockingWriter) {
	w := &blockingWriter{ResponseRecorder: httptest.NewRecorder(), started: make(chan struct{}), unblock: make(chan struct{})}
	return w, w
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	if !w.once {
		w.once = true
		close(w.started)
		<-w.unblock
	}
	return w.ResponseRecorder.Write(p)
}

func TestMaxOpenFlagBoundsOpenDatabases(t *testing.T) {
	f := newFixtureWith(t, func(c *config.Config) { c.MaxOpen = 2 })
	for _, id := range []string{"a", "b", "c"} {
		f.createDB(id)
		if rec := f.post("/db/"+id+"/v3/pipeline", f.token(id)); rec.Code != 200 {
			t.Fatalf("%s: status %d: %s", id, rec.Code, rec.Body)
		}
		if n := f.s.manager.OpenCount(); n > 2 {
			t.Fatalf("%d databases open after %s, want at most 2", n, id)
		}
	}
}

func TestMaxValueBytesReachesEngine(t *testing.T) {
	f := newFixtureWith(t, func(c *config.Config) { c.MaxValueBytes = 1 << 20 })
	f.createDB("abc")
	code, rec := f.sql("abc", "SELECT length(randomblob(2000000))")
	if code != 200 || !strings.Contains(rec.Body.String(), `"code":"SQLITE_TOOBIG"`) {
		t.Fatalf("status %d: %s", code, rec.Body)
	}
}
