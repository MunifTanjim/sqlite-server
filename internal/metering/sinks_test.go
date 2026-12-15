package metering

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func testRecs() []Record {
	t := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	return []Record{
		{DatabaseID: "d1", TenantID: "t1", Month: "2026-12", RowsReadDelta: 1, RowsWrittenDelta: 2, RowsRead: 3, RowsWritten: 4, Active: true, StorageBytes: 5, Time: t},
		{DatabaseID: "d2", TenantID: "t1", Month: "2026-12", Time: t},
	}
}

func TestWriterSinkJSONLines(t *testing.T) {
	var buf bytes.Buffer
	s := NewWriterSink(&buf)
	if err := s.Publish(context.Background(), testRecs()); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(&buf)
	var got []map[string]any
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		got = append(got, m)
	}
	if len(got) != 2 {
		t.Fatalf("lines = %d", len(got))
	}
	m := got[0]
	want := map[string]any{
		"database_id": "d1", "tenant_id": "t1", "month": "2026-12",
		"rows_read_delta": 1.0, "rows_written_delta": 2.0, "rows_read": 3.0, "rows_written": 4.0,
		"active": true, "storage_bytes": 5.0, "time": "2026-12-15T10:00:00Z",
	}
	if len(m) != len(want) {
		t.Fatalf("fields = %v", m)
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
}

func TestFileSinkAppendsAndMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.jsonl")
	for range 2 {
		s, c, err := NewFileSink(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Publish(context.Background(), testRecs()); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if n := bytes.Count(b, []byte("\n")); n != 4 {
		t.Fatalf("lines = %d", n)
	}
	st, _ := os.Stat(path)
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", st.Mode().Perm())
	}
}

func fastBackoff(t *testing.T) {
	old := webhookBackoff
	webhookBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { webhookBackoff = old })
}

func TestWebhookSinkSendsTokenAndBody(t *testing.T) {
	var auth, ct string
	var body []Record
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, ct = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		_ = json.NewDecoder(r.Body).Decode(&body)
	}))
	defer srv.Close()
	if err := NewWebhookSink(srv.URL, "sekret", nil).Publish(context.Background(), testRecs()); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer sekret" || ct != "application/json" || len(body) != 2 {
		t.Fatalf("auth=%q ct=%q body=%v", auth, ct, body)
	}
}

func TestWebhookSinkNoTokenNoHeader(t *testing.T) {
	var has bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, has = r.Header["Authorization"]
	}))
	defer srv.Close()
	if err := NewWebhookSink(srv.URL, "", nil).Publish(context.Background(), testRecs()); err != nil {
		t.Fatal(err)
	}
	if has {
		t.Fatal("unexpected Authorization header")
	}
}

func TestWebhookSinkRetries5xx(t *testing.T) {
	fastBackoff(t)
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	if err := NewWebhookSink(srv.URL, "", nil).Publish(context.Background(), testRecs()); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 2 {
		t.Fatalf("attempts = %d", n.Load())
	}
}

func TestWebhookSinkGivesUpAfterRetries(t *testing.T) {
	fastBackoff(t)
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	if err := NewWebhookSink(srv.URL, "", nil).Publish(context.Background(), testRecs()); err == nil {
		t.Fatal("want error")
	}
	if n.Load() != 4 {
		t.Fatalf("attempts = %d, want 4", n.Load())
	}
}

func TestWebhookSinkNoRetry4xx(t *testing.T) {
	fastBackoff(t)
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	if err := NewWebhookSink(srv.URL, "", nil).Publish(context.Background(), testRecs()); err == nil {
		t.Fatal("want error")
	}
	if n.Load() != 1 {
		t.Fatalf("attempts = %d", n.Load())
	}
}

func TestWebhookSinkCtxDeadline(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := NewWebhookSink(srv.URL, "", nil).Publish(ctx, testRecs())
	if err == nil || ctx.Err() == nil {
		t.Fatalf("err = %v", err)
	}
}

func TestWebhookSinkCtxCancelsBackoff(t *testing.T) {
	old := webhookBackoff
	webhookBackoff = []time.Duration{time.Hour}
	defer func() { webhookBackoff = old }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := NewWebhookSink(srv.URL, "", nil).Publish(ctx, testRecs())
	if err != context.DeadlineExceeded || time.Since(start) > 5*time.Second {
		t.Fatalf("err = %v", err)
	}
}

func TestParseSink(t *testing.T) {
	path := filepath.Join(t.TempDir(), "u.jsonl")
	s, c, err := ParseSink("none", "")
	if err != nil || s != nil || c != nil {
		t.Fatalf("none: %v %v %v", s, c, err)
	}
	s, c, err = ParseSink("stdout", "")
	if err != nil || s == nil || c == nil || c.Close() != nil {
		t.Fatalf("stdout: %v", err)
	}
	s, c, err = ParseSink("file:"+path, "")
	if err != nil || s == nil || c == nil {
		t.Fatalf("file: %v", err)
	}
	_ = c.Close()
	for _, spec := range []string{"webhook:http://x/y", "webhook:https://x/y"} {
		s, c, err = ParseSink(spec, "tok")
		if err != nil || s == nil || c == nil {
			t.Fatalf("%s: %v", spec, err)
		}
		_ = c.Close()
	}
	for _, spec := range []string{"webhook:ftp://x", "webhook:", "file:", "bogus", ""} {
		if _, _, err := ParseSink(spec, ""); err == nil {
			t.Errorf("%q: want error", spec)
		}
	}
}
