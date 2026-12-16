package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

func newMeteringFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	cfg := f.s.cfg
	cfg.Engine = "sqlite"
	cfg.EngineLib = enginetest.LibPath(t, "sqlite")
	return rebuild(t, f, cfg)
}

// rebuild replaces the fixture's server with one built from cfg, on the same data dir.
func rebuild(t *testing.T, f *fixture, cfg config.Config) *fixture {
	t.Helper()
	f.s.closeResources()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.closeResources() })
	f.s = s
	f.issuer.Store = s.store
	return f
}

func (f *fixture) postBody(token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", "/db/db1/v2/pipeline", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	return rec
}

func TestMeterRecordsUsageAndActive(t *testing.T) {
	f := newMeteringFixture(t)
	f.createDB("db1")
	tok := f.token("db1")
	mk := `{"requests":[{"type":"execute","stmt":{"sql":"CREATE TABLE t(x)"}},{"type":"close"}]}`
	ins := `{"requests":[{"type":"execute","stmt":{"sql":"INSERT INTO t VALUES (1),(2)"}},{"type":"close"}]}`
	for _, body := range []string{mk, ins, ins} {
		if rec := f.postBody(tok, body); rec.Code != 200 {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
	}
	ctx := context.Background()
	if err := f.s.meter.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	u, err := f.s.store.GetUsage(ctx, "db1", time.Now().UTC().Format("2006-01"))
	if err != nil {
		t.Fatal(err)
	}
	if !u.Active {
		t.Error("database not active")
	}
	if u.RowsWritten != 6 {
		t.Errorf("RowsWritten = %d, want 6 (4 inserted rows, and 2 for CREATE TABLE)", u.RowsWritten)
	}
}

func TestMeterUnauthorizedNotActive(t *testing.T) {
	f := newMeteringFixture(t)
	f.createDB("db1")
	if rec := f.postBody("bogus", pipeline); rec.Code != 401 {
		t.Fatalf("status %d", rec.Code)
	}
	ctx := context.Background()
	if err := f.s.meter.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	u, err := f.s.store.GetUsage(ctx, "db1", time.Now().UTC().Format("2006-01"))
	if err != nil {
		t.Fatal(err)
	}
	if u.Active {
		t.Error("database active after a 401")
	}
}

func (f *fixture) admin(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+f.s.cfg.AdminToken)
	rec := httptest.NewRecorder()
	f.s.admin.Handler.ServeHTTP(rec, req)
	return rec
}

func TestAdminQuotaPatchAndReset(t *testing.T) {
	f := newMeteringFixture(t)
	f.createDB("db1")
	tok := f.token("db1")
	mk := `{"requests":[{"type":"execute","stmt":{"sql":"CREATE TABLE t(x)"}},{"type":"close"}]}`
	ins := `{"requests":[{"type":"execute","stmt":{"sql":"INSERT INTO t VALUES (1),(2),(3)"}},{"type":"close"}]}`
	if rec := f.postBody(tok, mk); rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if rec := f.postBody(tok, ins); rec.Code != 200 || strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
		t.Fatalf("unlimited write failed: %d %s", rec.Code, rec.Body)
	}

	if rec := f.admin("PATCH", "/v1/databases/db1", `{"rows_written_quota":1}`); rec.Code != 200 {
		t.Fatalf("patch: %d %s", rec.Code, rec.Body)
	}
	rec := f.postBody(tok, ins)
	if !strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
		t.Fatalf("write over quota not blocked: %d %s", rec.Code, rec.Body)
	}

	if rec := f.admin("POST", "/v1/databases/db1/usage/reset", ""); rec.Code != 204 {
		t.Fatalf("reset: %d %s", rec.Code, rec.Body)
	}
	rec = f.postBody(tok, ins)
	if rec.Code != 200 || strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
		t.Fatalf("write after reset blocked: %d %s", rec.Code, rec.Body)
	}
}
