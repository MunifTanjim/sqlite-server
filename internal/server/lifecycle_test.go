package server

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

type pipeResp struct {
	Baton   *string `json:"baton"`
	Results []struct {
		Type     string `json:"type"`
		Response *struct {
			Result *struct {
				Rows [][]struct {
					Value string `json:"value"`
				} `json:"rows"`
			} `json:"result"`
		} `json:"response"`
		Error *struct {
			Code string `json:"code"`
		} `json:"error"`
	} `json:"results"`
}

func pipe(baton string, sqls ...string) string {
	b := "null"
	if baton != "" {
		b = `"` + baton + `"`
	}
	var reqs []string
	for _, s := range sqls {
		if s == "close" {
			reqs = append(reqs, `{"type":"close"}`)
			continue
		}
		q, _ := json.Marshal(s)
		reqs = append(reqs, `{"type":"execute","stmt":{"sql":`+string(q)+`}}`)
	}
	return `{"baton":` + b + `,"requests":[` + strings.Join(reqs, ",") + `]}`
}

func doPipe(t *testing.T, h http.Handler, path, token, body string) (int, pipeResp) {
	t.Helper()
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var r pipeResp
	if rec.Code == 200 {
		if err := json.Unmarshal(rec.Body.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		for i, res := range r.Results {
			if res.Type != "ok" {
				t.Fatalf("result %d: %+v (%s)", i, res.Error, rec.Body)
			}
		}
	}
	return rec.Code, r
}

func TestOpenTransactionRolledBackOnRestart(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	cl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	al, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.s.Serve(ctx, cl, al) }()

	post := func(body string) pipeResp {
		req, _ := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("status %d: %s", resp.StatusCode, b)
		}
		var r pipeResp
		if err := json.Unmarshal(b, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	post(pipe("", "CREATE TABLE t(x)", "close"))
	r := post(pipe("", "BEGIN", "INSERT INTO t VALUES (1)"))
	if r.Baton == nil {
		t.Fatal("stream not kept open")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}

	s2, err := New(f.s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.closeResources()
	code, r := doPipe(t, s2.ClientHandler(), "/db/abc/v3/pipeline", tok, pipe("", "SELECT count(*) FROM t", "close"))
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	if got := r.Results[0].Response.Result.Rows[0][0].Value; got != "0" {
		t.Fatalf("uncommitted row survived restart: count=%s", got)
	}
}

func TestDeleteDBWithLiveStream(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	h := f.s.ClientHandler()
	code, r := doPipe(t, h, "/db/abc/v3/pipeline", tok, pipe("", "CREATE TABLE t(x)", "BEGIN", "INSERT INTO t VALUES (1)"))
	if code != 200 || r.Baton == nil {
		t.Fatalf("status %d baton %v", code, r.Baton)
	}

	req := httptest.NewRequest("DELETE", "/v1/databases/abc", nil)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	rec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(rec, req)
	if rec.Code/100 != 2 {
		t.Fatalf("delete: status %d: %s", rec.Code, rec.Body)
	}

	code, _ = doPipe(t, h, "/db/abc/v3/pipeline", tok, pipe(*r.Baton, "SELECT 1"))
	if code != 404 {
		t.Fatalf("baton after delete: status %d", code)
	}
	if _, err := f.s.registry.Take("abc", *r.Baton); err == nil {
		t.Fatal("stream still registered after delete")
	}
	if n := f.s.manager.OpenCount(); n != 0 {
		t.Fatalf("database still open after delete: %d", n)
	}
}

func TestShutdownFlushesUsage(t *testing.T) {
	f := newFixture(t)
	cfg := f.s.cfg
	cfg.Engine = "sqlite"
	cfg.EngineLib = enginetest.LibPath(t, "sqlite")
	f = rebuild(t, f, cfg)
	f.createDB("abc")
	tok := f.token("abc")
	cl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	al, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.s.Serve(ctx, cl, al) }()

	body := pipe("", "CREATE TABLE t(x)", "INSERT INTO t VALUES (1),(2),(3)", "close")
	req, _ := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}

	s2, err := New(f.s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.closeResources()
	u, err := s2.store.GetUsage(context.Background(), "abc", time.Now().UTC().Format("2006-01"))
	if err != nil {
		t.Fatal(err)
	}
	if u.RowsWritten < 3 || !u.Active {
		t.Errorf("usage after shutdown: rows_written=%d active=%v, want >= 3 and active", u.RowsWritten, u.Active)
	}
	if u.StorageBytes <= 0 {
		t.Errorf("storage_bytes = %d, want > 0", u.StorageBytes)
	}
}

func TestNewRejectsBadUsageSink(t *testing.T) {
	f := newFixture(t)
	cfg := f.s.cfg
	f.s.closeResources() // releases the data directory lock
	cfg.UsageSink = "bogus"
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "--usage-sink") {
		t.Fatalf("err = %v, want error naming --usage-sink", err)
	}
}

func TestShutdownFlushesCloseSamples(t *testing.T) {
	f := newFixture(t)
	cfg := f.s.cfg
	cfg.Engine = "sqlite"
	cfg.EngineLib = enginetest.LibPath(t, "sqlite")
	f = rebuild(t, f, cfg)
	f.createDB("abc")
	tok := f.token("abc")
	cl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	al, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.s.Serve(ctx, cl, al) }()

	body := pipe("", "CREATE TABLE t(x)", "INSERT INTO t VALUES (1),(2),(3)", "close")
	req, _ := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}

	fi, err := os.Stat(filepath.Join(f.s.cfg.DataDir, "dbs", "abc", "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	s2, err := New(f.s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.closeResources()
	d, err := s2.store.GetDatabase(context.Background(), "abc")
	if err != nil {
		t.Fatal(err)
	}
	if d.StorageBytes != fi.Size() || d.StorageSampledAt == nil {
		t.Fatalf("storage_bytes=%d sampled_at=%v, want %d and set", d.StorageBytes, d.StorageSampledAt, fi.Size())
	}
}
