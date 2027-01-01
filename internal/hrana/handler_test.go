package hrana

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

type hfix struct {
	t   *testing.T
	m   *dbmanager.Manager
	reg *Registry
	h   http.Handler
}

func newHFix(t *testing.T, ho HandlerOptions, idle time.Duration) *hfix {
	t.Helper()
	return newHFixReg(t, ho, idle, RegistryOptions{})
}

func newHFixReg(t *testing.T, ho HandlerOptions, idle time.Duration, ro RegistryOptions) *hfix {
	t.Helper()
	m := dbmanager.New(enginetest.Engine(t), t.TempDir(), dbmanager.Options{IdleTimeout: idle})
	ro.Secret = []byte(strings.Repeat("s", 32))
	if ro.IdleTimeout == 0 {
		ro.IdleTimeout = time.Minute
	}
	reg, err := NewRegistry(ro)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reg.Close(); m.Close() })
	return &hfix{t: t, m: m, reg: reg, h: NewHandler(reg, ho)}
}

func (f *hfix) do(method, path, body string) *httptest.ResponseRecorder {
	f.t.Helper()
	hd, err := f.m.Acquire(context.Background(), "db1", engine.OpenOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req = req.WithContext(WithTarget(req.Context(), Target{DBID: "db1", Handle: hd}))
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

func pipeBody(baton string, reqs ...string) string {
	b := "null"
	if baton != "" {
		b = `"` + baton + `"`
	}
	return `{"baton":` + b + `,"requests":[` + strings.Join(reqs, ",") + `]}`
}

func exec(sql string) string {
	b, _ := json.Marshal(sql)
	return `{"type":"execute","stmt":{"sql":` + string(b) + `}}`
}

func decodePipe(t *testing.T, rec *httptest.ResponseRecorder) PipelineRespBody {
	t.Helper()
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var r struct {
		Baton   *string `json:"baton"`
		Results []struct {
			Type  string `json:"type"`
			Error *Error `json:"error"`
		} `json:"results"`
	}
	json.Unmarshal(rec.Body.Bytes(), &r)
	return PipelineRespBody{Baton: r.Baton}
}

func TestHandlerPipelineGolden(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, time.Minute)
	rec := f.do("POST", "/v3/pipeline", pipeBody("", exec("SELECT 1 AS a"), `{"type":"close"}`))
	want := `{"baton":null,"base_url":null,"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[{"name":"a","decltype":null}],"rows":[[{"type":"integer","value":"1"}]],"affected_row_count":0,"last_insert_rowid":null,"rows_read":0,"rows_written":0,"query_duration_ms":`
	got := rec.Body.String()
	if !strings.HasPrefix(got, want) {
		t.Fatalf("got %s", got)
	}
	if !strings.HasSuffix(strings.TrimSpace(got), `}}},{"type":"ok","response":{"type":"close"}}]}`) {
		t.Fatalf("got %s", got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatal(ct)
	}
}

func TestHandlerV2GetAutocommit(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, time.Minute)
	rec := f.do("POST", "/v2/pipeline", pipeBody("", `{"type":"get_autocommit"}`, `{"type":"close"}`))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"is_autocommit":true`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestHandlerTransactionAcrossRequests(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, time.Minute)
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("CREATE TABLE t(x)"), exec("BEGIN"), exec("INSERT INTO t VALUES (1)"))))
	if r.Baton == nil {
		t.Fatal("want baton")
	}
	r2 := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("COMMIT"))))
	if r2.Baton != nil {
		t.Fatal("stateless stream should end")
	}
	rec := f.do("POST", "/v3/pipeline", pipeBody("", exec("SELECT count(*) FROM t"), `{"type":"close"}`))
	if !strings.Contains(rec.Body.String(), `"value":"1"`) {
		t.Fatal(rec.Body)
	}
	// old baton is stale
	rec = f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("SELECT 1")))
	if rec.Code != 404 {
		t.Fatalf("stale baton: %d", rec.Code)
	}
}

func TestHandlerErrors(t *testing.T) {
	f := newHFix(t, HandlerOptions{MaxRequestBytes: 200}, 30*time.Millisecond)
	for name, tc := range map[string]struct {
		method, path, body string
		code               int
	}{
		"malformed":   {"POST", "/v3/pipeline", `{nope`, 400},
		"unknown typ": {"POST", "/v3/pipeline", `{"baton":null,"requests":[{"type":"bogus"}]}`, 400},
		"oversized":   {"POST", "/v3/pipeline", `{"baton":null,"requests":[],"pad":"` + strings.Repeat("x", 500) + `"}`, 400},
		"cursor bad":  {"POST", "/v3/cursor", `[`, 400},
		"bad baton":   {"POST", "/v3/pipeline", pipeBody("AAAA", exec("SELECT 1")), 404},
		"protobuf":    {"GET", "/v3-protobuf", "", 404},
		"other":       {"GET", "/nope", "", 404},
		"get pipe":    {"GET", "/v3/pipeline", "", 404},
		"v2":          {"GET", "/v2", "", 200},
		"v3":          {"GET", "/v3", "", 200},
	} {
		rec := f.do(tc.method, tc.path, tc.body)
		if rec.Code != tc.code {
			t.Errorf("%s: got %d want %d (%s)", name, rec.Code, tc.code, rec.Body)
		}
		if tc.code == 404 || tc.code == 400 {
			var e map[string]string
			if json.Unmarshal(rec.Body.Bytes(), &e) != nil || e["error"] == "" {
				t.Errorf("%s: bad error body %s", name, rec.Body)
			}
		}
	}
	// every early-error path must have released its handle
	eventuallyIdle(t, f)
}

func eventuallyIdle(t *testing.T, f *hfix) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if f.m.OpenCount() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("db still open: handle leaked (OpenCount=%d)", f.m.OpenCount())
}

func TestHandlerBusyBaton(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, time.Minute)
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("BEGIN"))))
	l, err := f.reg.Take("db1", *r.Baton)
	if err != nil {
		t.Fatal(err)
	}
	// Rotate issues the baton for the next request while the lease is held.
	b := l.Rotate()
	rec := f.do("POST", "/v3/pipeline", pipeBody(b, exec("SELECT 1")))
	if rec.Code != 400 {
		t.Fatalf("busy: %d", rec.Code)
	}
	l.End(false)
}

func TestHandlerCursor(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, 30*time.Millisecond)
	body := `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1 AS a"}},{"stmt":{"sql":"SELEC"}}]}}`
	rec := f.do("POST", "/v3/cursor", body)
	if rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/x-ndjson" {
		t.Fatal(ct)
	}
	var lines []map[string]any
	sc := bufio.NewScanner(rec.Body)
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, m)
	}
	if lines[0]["baton"] == nil || lines[0]["base_url"] != nil {
		t.Fatalf("header %v", lines[0])
	}
	var types []string
	for _, l := range lines[1:] {
		types = append(types, l["type"].(string))
	}
	want := "step_begin,row,step_end,step_error,replication_index"
	if strings.Join(types, ",") != want {
		t.Fatalf("got %v", types)
	}
	// the header baton continues the stream
	baton := lines[0]["baton"].(string)
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody(baton, exec("SELECT 1"), `{"type":"close"}`)))
	if r.Baton != nil {
		t.Fatal("closed")
	}
	eventuallyIdle(t, f)
}

func TestHandlerPipelineResponseCap(t *testing.T) {
	f := newHFix(t, HandlerOptions{MaxResponseBytes: 4096}, time.Minute)
	setup := f.do("POST", "/v3/pipeline", pipeBody("", exec("CREATE TABLE big(v)"),
		exec("INSERT INTO big SELECT randomblob(100) FROM generate_series(1,200)"), `{"type":"close"}`))
	if setup.Code != 200 {
		t.Fatal(setup.Body)
	}
	if strings.Contains(setup.Body.String(), `"error"`) {
		t.Skipf("generate_series unavailable: %s", setup.Body)
	}
	// budget is pipeline-wide: each statement alone fits, together they do not
	rec := f.do("POST", "/v3/pipeline", pipeBody("", exec("SELECT v FROM big"), `{"type":"close"}`))
	if !strings.Contains(rec.Body.String(), "RESPONSE_TOO_LARGE") {
		t.Fatalf("want RESPONSE_TOO_LARGE: %.300s", rec.Body)
	}
	if rec.Body.Len() > 64<<10 {
		t.Fatalf("response not capped: %d bytes", rec.Body.Len())
	}
	// cursor is uncapped
	c := f.do("POST", "/v3/cursor", `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT v FROM big"}}]}}`)
	if strings.Contains(c.Body.String(), "RESPONSE_TOO_LARGE") || strings.Count(c.Body.String(), `"type":"row"`) != 200 {
		t.Fatalf("cursor capped: %d bytes", c.Body.Len())
	}
}

func TestHandlerBudgetResetPerRequest(t *testing.T) {
	f := newHFix(t, HandlerOptions{MaxResponseBytes: 4096}, time.Minute)
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("CREATE TABLE b(v)"), exec("BEGIN"),
		exec("INSERT INTO b SELECT randomblob(100) FROM generate_series(1,20)"))))
	baton := *r.Baton
	for i := 0; i < 3; i++ {
		rec := f.do("POST", "/v3/pipeline", pipeBody(baton, exec("SELECT v FROM b")))
		if strings.Contains(rec.Body.String(), "RESPONSE_TOO_LARGE") {
			t.Fatalf("iteration %d: budget not reset: %.200s", i, rec.Body)
		}
		baton = *decodePipe(t, rec).Baton
	}
	f.do("POST", "/v3/pipeline", pipeBody(baton, `{"type":"close"}`))
}

func TestHandlerHandleLifetime(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, 30*time.Millisecond)
	// stateless pipeline: handle released, db idle-closes
	decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("SELECT 1"))))
	eventuallyIdle(t, f)

	// open transaction: stream keeps the db open
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("BEGIN"))))
	if r.Baton == nil {
		t.Fatal("want baton")
	}
	time.Sleep(300 * time.Millisecond)
	if f.m.OpenCount() != 1 {
		t.Fatalf("db closed under an open transaction: %d", f.m.OpenCount())
	}
	// request on the existing stream must not leak or steal the handle
	r = decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("SELECT 1"))))
	time.Sleep(300 * time.Millisecond)
	if f.m.OpenCount() != 1 {
		t.Fatalf("db closed under an open transaction: %d", f.m.OpenCount())
	}
	decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("COMMIT"))))
	eventuallyIdle(t, f)
}

func TestHandlerClientDisconnectEndsLease(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, 30*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	hd, _ := f.m.Acquire(ctx, "db1", engine.OpenOptions{})
	req := httptest.NewRequest("POST", "/v3/cursor",
		strings.NewReader(`{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}}]}}`))
	req = req.WithContext(WithTarget(ctx, Target{DBID: "db1", Handle: hd}))
	cancel()
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	// lease ended: stream is retained and can be taken via the header baton
	var hdr CursorRespBody
	json.NewDecoder(rec.Body).Decode(&hdr)
	if hdr.Baton == nil {
		t.Fatal("no header")
	}
	l, err := f.reg.Take("db1", *hdr.Baton)
	if err != nil {
		t.Fatalf("lease left taken: %v", err)
	}
	l.End(false)
	eventuallyIdle(t, f)
}

func TestHandlerCloseMustBeLast(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, 30*time.Millisecond)
	rec := f.do("POST", "/v3/pipeline", pipeBody("", exec("BEGIN"), `{"type":"close"}`, exec("SELECT 1")))
	if rec.Code != 400 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	eventuallyIdle(t, f)
}

func (f *hfix) doRO(path, body string) *httptest.ResponseRecorder {
	f.t.Helper()
	hd, err := f.m.Acquire(context.Background(), "db1", engine.OpenOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	req = req.WithContext(WithTarget(req.Context(), Target{DBID: "db1", ReadOnly: true, Handle: hd}))
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

func TestHandlerReadOnlyTokenCannotUseRWBaton(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, time.Minute)
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("CREATE TABLE t(x)"), exec("BEGIN"))))
	rec := f.doRO("/v3/pipeline", pipeBody(*r.Baton, exec("INSERT INTO t VALUES (1)")))
	if rec.Code != 403 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	rec = f.doRO("/v3/cursor", `{"baton":"`+*r.Baton+`","batch":{"steps":[]}}`)
	if rec.Code != 403 {
		t.Fatalf("cursor got %d %s", rec.Code, rec.Body)
	}
	// owner keeps its baton
	r2 := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("COMMIT"))))
	if r2.Baton != nil {
		t.Fatal("want stream ended")
	}
}

func TestHandlerRWTokenOnROStreamAllowed(t *testing.T) {
	f := newHFix(t, HandlerOptions{}, time.Minute)
	f.do("POST", "/v3/pipeline", pipeBody("", exec("CREATE TABLE t(x)"), `{"type":"close"}`))
	rec := f.doRO("/v3/pipeline", pipeBody("", exec("BEGIN")))
	r := decodePipe(t, rec)
	if r.Baton == nil {
		t.Fatal("want baton")
	}
	rec = f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("SELECT 1"), `{"type":"close"}`))
	if rec.Code != 200 {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
}

func TestHandlerStrictBody(t *testing.T) {
	f := newHFix(t, HandlerOptions{MaxRequestBytes: 100}, 30*time.Millisecond)
	for name, tc := range map[string]struct{ path, body string }{
		"pipeline trailing": {"/v3/pipeline", `{"baton":null,"requests":[]}garbage`},
		"cursor trailing":   {"/v3/cursor", `{"baton":null,"batch":{"steps":[]}}garbage`},
		"pipeline big":      {"/v3/pipeline", `{"baton":null,"requests":[]}` + strings.Repeat(" ", 200)},
		"cursor big":        {"/v3/cursor", `{"baton":null,"batch":{"steps":[]}}` + strings.Repeat(" ", 200)},
	} {
		if rec := f.do("POST", tc.path, tc.body); rec.Code != 400 {
			t.Errorf("%s: got %d %s", name, rec.Code, rec.Body)
		}
	}
	eventuallyIdle(t, f)
}

func TestHandlerTooManyStreams(t *testing.T) {
	f := newHFixReg(t, HandlerOptions{}, 20*time.Millisecond, RegistryOptions{MaxStreamsPerDB: 2})
	var batons []string
	for range 2 {
		r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("BEGIN"))))
		batons = append(batons, *r.Baton)
	}
	for _, path := range []string{"/v3/pipeline", "/v3/cursor"} {
		body := pipeBody("", exec("SELECT 1"))
		if path == "/v3/cursor" {
			body = `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}}]}}`
		}
		rec := f.do("POST", path, body)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s: status %d: %s", path, rec.Code, rec.Body)
		}
		var e map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e["error"] != "too many open streams" {
			t.Fatalf("%s: body %s", path, rec.Body)
		}
	}
	// Existing streams keep working.
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody(batons[0], exec("SELECT 1"))))
	batons[0] = *r.Baton
	for _, b := range batons {
		f.do("POST", "/v3/pipeline", pipeBody(b, `{"type":"close"}`))
	}
	f.reg.mu.Lock()
	open := len(f.reg.streams)
	f.reg.mu.Unlock()
	if open != 0 {
		t.Fatalf("%d streams still registered", open)
	}
	eventuallyIdle(t, f)
}

// deadlineWriter records write deadlines and fails every write after the
// first okWrites.
type deadlineWriter struct {
	*httptest.ResponseRecorder
	okWrites  int
	writes    int
	deadlines []time.Time
}

func (w *deadlineWriter) SetWriteDeadline(t time.Time) error {
	w.deadlines = append(w.deadlines, t)
	return nil
}

func (w *deadlineWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.okWrites >= 0 && w.writes > w.okWrites {
		return 0, os.ErrDeadlineExceeded
	}
	return w.ResponseRecorder.Write(p)
}

func (f *hfix) serve(w http.ResponseWriter, path, body string) {
	f.t.Helper()
	hd, err := f.m.Acquire(context.Background(), "db1", engine.OpenOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	req = req.WithContext(WithTarget(req.Context(), Target{DBID: "db1", Handle: hd}))
	f.h.ServeHTTP(w, req)
}

func TestHandlerCursorWriteDeadline(t *testing.T) {
	f := newHFix(t, HandlerOptions{WriteTimeout: time.Hour}, 30*time.Millisecond)
	decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("CREATE TABLE w(x)"), `{"type":"close"}`)))

	w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder(), okWrites: 1}
	start := time.Now()
	f.serve(w, "/v3/cursor", `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}},{"stmt":{"sql":"INSERT INTO w VALUES (1)"}}]}}`)
	if len(w.deadlines) < 2 {
		t.Fatalf("deadlines set %d times, want one per entry", len(w.deadlines))
	}
	for _, d := range w.deadlines {
		if d.Before(start.Add(time.Hour)) || d.After(time.Now().Add(time.Hour)) {
			t.Fatalf("deadline %v not now+WriteTimeout", d)
		}
	}
	var hdr CursorRespBody
	if err := json.NewDecoder(w.Body).Decode(&hdr); err != nil || hdr.Baton == nil {
		t.Fatalf("header: %v %s", err, w.Body)
	}
	if _, err := f.reg.Take("db1", *hdr.Baton); err != ErrStreamNotFound {
		t.Fatalf("stream kept after write failure: %v", err)
	}
	rec := f.do("POST", "/v3/pipeline", pipeBody("", exec("SELECT count(*) FROM w"), `{"type":"close"}`))
	if !strings.Contains(rec.Body.String(), `"rows":[[{"type":"integer","value":"0"}]]`) {
		t.Fatalf("stepping continued after write failure: %s", rec.Body)
	}
	eventuallyIdle(t, f)
}

func TestHandlerPipelineWriteDeadline(t *testing.T) {
	f := newHFix(t, HandlerOptions{WriteTimeout: time.Hour}, 30*time.Millisecond)
	w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder(), okWrites: -1}
	start := time.Now()
	f.serve(w, "/v3/pipeline", pipeBody("", exec("SELECT 1"), `{"type":"close"}`))
	if w.Code != 200 || len(w.deadlines) != 1 || w.deadlines[0].Before(start.Add(time.Hour)) {
		t.Fatalf("status %d deadlines %v", w.Code, w.deadlines)
	}
	eventuallyIdle(t, f)
}

func TestStoredAliasAmplificationBounded(t *testing.T) {
	const budget = 10 << 20
	f := newHFix(t, HandlerOptions{MaxResponseBytes: budget}, time.Minute)
	sql, _ := json.Marshal(aliasSQL(1 << 20))
	reqs := []string{`{"type":"store_sql","sql_id":1,"sql":` + string(sql) + `}`}
	for range 100 {
		reqs = append(reqs, `{"type":"execute","stmt":{"sql_id":1}}`)
	}
	for range 100 {
		reqs = append(reqs, `{"type":"describe","sql_id":1}`)
	}
	rec := f.do("POST", "/v3/pipeline", pipeBody("", append(reqs, `{"type":"close"}`)...))
	if rec.Code != 200 {
		t.Fatalf("status %d: %.300s", rec.Code, rec.Body)
	}
	var body struct {
		Results []json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Results) != len(reqs)+1 {
		t.Fatalf("%d results", len(body.Results))
	}
	results, _ := json.Marshal(body.Results)
	if limit := budget + 256*len(body.Results); len(results) > limit {
		t.Fatalf("results %d bytes > %d", len(results), limit)
	}
	for _, i := range []int{100, 200} {
		var r StreamResult
		if err := json.Unmarshal(body.Results[i], &r); err != nil {
			t.Fatal(err)
		}
		if r.Type != "error" || r.Error.Code != "RESPONSE_TOO_LARGE" {
			t.Fatalf("result %d: %.200s", i, body.Results[i])
		}
	}
}

var timeoutOpts = HandlerOptions{StatementTimeout: 200 * time.Millisecond, RequestTimeout: 500 * time.Millisecond}

func TestRequestTimeoutKeepsClose(t *testing.T) {
	f := newHFix(t, timeoutOpts, 30*time.Millisecond)
	reqs := make([]string, 0, 11)
	for range 10 {
		reqs = append(reqs, exec(endlessSQL))
	}
	reqs = append(reqs, `{"type":"close"}`)
	start := time.Now()
	rec := f.do("POST", "/v3/pipeline", pipeBody("", reqs...))
	if d := time.Since(start); d >= 800*time.Millisecond {
		t.Errorf("took %s, want under 800ms", d)
	}
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var r struct {
		Baton   *string `json:"baton"`
		Results []struct {
			Type     string `json:"type"`
			Error    *Error `json:"error"`
			Response struct {
				Type string `json:"type"`
			} `json:"response"`
		} `json:"results"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if r.Baton != nil {
		t.Errorf("baton %q after close", *r.Baton)
	}
	if len(r.Results) != 11 {
		t.Fatalf("%d results", len(r.Results))
	}
	last := r.Results[10]
	if last.Type != "ok" || last.Response.Type != "close" {
		t.Errorf("close result: %+v", last)
	}
	if e := r.Results[9].Error; e == nil || e.Code != "SQLITE_INTERRUPT" || e.Message != "request timed out after 500ms" {
		t.Errorf("last execute: want request timeout, got %+v", e)
	}
	eventuallyIdle(t, f)
}

func TestRequestTimeoutStopsCursor(t *testing.T) {
	f := newHFix(t, timeoutOpts, 30*time.Millisecond)
	steps := make([]string, 10)
	for i := range steps {
		b, _ := json.Marshal(endlessSQL)
		steps[i] = `{"stmt":{"sql":` + string(b) + `}}`
	}
	rec := f.do("POST", "/v3/cursor", `{"baton":null,"batch":{"steps":[`+strings.Join(steps, ",")+`]}}`)
	if rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	var lines []CursorEntry
	sc := bufio.NewScanner(rec.Body)
	sc.Scan() // header
	for sc.Scan() {
		var e CursorEntry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, e)
	}
	if len(lines) == 0 {
		t.Fatal("no entries")
	}
	last := lines[len(lines)-1]
	if last.Type != "step_error" || last.Error == nil || last.Error.Code != "SQLITE_INTERRUPT" || last.Error.Message != "request timed out after 500ms" {
		t.Errorf("want a request-timeout step_error last, got %+v", last)
	}
	for _, e := range lines {
		if e.Type == "replication_index" {
			t.Error("replication_index after request timeout")
		}
	}
}

func TestRequestTimeoutInTransactionKeepsBaton(t *testing.T) {
	f := newHFix(t, timeoutOpts, 30*time.Millisecond)
	r := decodePipe(t, f.do("POST", "/v3/pipeline", pipeBody("", exec("BEGIN"))))
	if r.Baton == nil {
		t.Fatal("no baton after BEGIN")
	}
	reqs := make([]string, 10)
	for i := range reqs {
		reqs[i] = exec(endlessSQL)
	}
	rec := f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, reqs...))
	if !strings.Contains(rec.Body.String(), "request timed out after 500ms") {
		t.Fatalf("no request timeout: %s", rec.Body)
	}
	r = decodePipe(t, rec)
	if r.Baton == nil {
		t.Fatal("no baton after a timed-out request inside a transaction")
	}
	rec = f.do("POST", "/v3/pipeline", pipeBody(*r.Baton, exec("ROLLBACK"), `{"type":"get_autocommit"}`, `{"type":"close"}`))
	var out struct {
		Baton   *string `json:"baton"`
		Results []struct {
			Type     string `json:"type"`
			Error    *Error `json:"error"`
			Response struct {
				IsAutocommit *bool `json:"is_autocommit"`
			} `json:"response"`
		} `json:"results"`
	}
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Results) != 3 || out.Results[0].Type != "ok" || out.Results[1].Response.IsAutocommit == nil || !*out.Results[1].Response.IsAutocommit {
		t.Fatalf("ROLLBACK on the baton: %s", rec.Body)
	}
	eventuallyIdle(t, f)
}

// A stream checks the backup lag of the database instance it was opened on:
// the handle it holds keeps that instance open for the stream's life, so a
// later request's target does not replace the stream's lag func.
func TestHandlerBackupLagBoundToStream(t *testing.T) {
	var refused int
	f := newHFix(t, HandlerOptions{MaxUnsynced: 2 * time.Second, OnBackupRefused: func() { refused++ }}, time.Minute)
	var lag time.Duration
	var resolved int
	do := func(fn func() time.Duration, body string) *httptest.ResponseRecorder {
		t.Helper()
		hd, err := f.m.Acquire(context.Background(), "db1", engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		resolve := func() func() time.Duration { resolved++; return fn }
		req := httptest.NewRequest("POST", "/v3/pipeline", strings.NewReader(body))
		req = req.WithContext(WithTarget(req.Context(), Target{DBID: "db1", Handle: hd, BackupLag: resolve}))
		rec := httptest.NewRecorder()
		f.h.ServeHTTP(rec, req)
		return rec
	}
	rec := do(func() time.Duration { return lag }, pipeBody("", exec("CREATE TABLE t(x)"), exec("BEGIN")))
	baton := decodePipe(t, rec).Baton
	if baton == nil {
		t.Fatalf("no baton: %s", rec.Body)
	}
	lag = 3 * time.Second
	rec = do(func() time.Duration { return 0 }, pipeBody(*baton, exec("INSERT INTO t VALUES (1)"), `{"type":"close"}`))
	if !strings.Contains(rec.Body.String(), `"code":"BACKUP_UNAVAILABLE"`) || refused != 1 {
		t.Fatalf("refused %d, body %s", refused, rec.Body)
	}
	if resolved != 1 {
		t.Fatalf("lag func resolved %d times, want once, for the new stream", resolved)
	}
}
