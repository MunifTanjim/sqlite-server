package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

type fixture struct {
	t       *testing.T
	s       *Server
	dataDir string
	issuer  *auth.Issuer
}

func newFixture(t *testing.T) *fixture { return newFixtureWith(t, nil) }

func newFixtureWith(t *testing.T, mod func(*config.Config)) *fixture {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{
		Listen:           "127.0.0.1:0",
		AdminListen:      "127.0.0.1:0",
		DataDir:          dir,
		AdminToken:       strings.Repeat("a", 32),
		KeyFile:          filepath.Join(dir, "token-key.pem"),
		IdleTimeout:      time.Minute,
		StreamTimeout:    time.Minute,
		ShutdownTimeout:  time.Second,
		MaxRequestBytes:  10 << 20,
		MaxResponseBytes: 10 << 20,
		Engine:           "sqlite",
		EngineLib:        enginetest.LibPath(t, "sqlite"),
	}
	if mod != nil {
		mod(&cfg)
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.closeResources() })
	key, err := auth.LoadPrivateKey(cfg.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, s: s, dataDir: cfg.DataDir, issuer: &auth.Issuer{Key: key, Store: s.store}}
}

func (f *fixture) createDB(id string) {
	f.t.Helper()
	err := f.s.store.CreateDatabase(context.Background(), meta.Database{ID: id, TenantID: "t1", CreatedAt: time.Now(), MaxSizeBytes: 1 << 30})
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) token(dbID string) string {
	f.t.Helper()
	tok, _, err := f.issuer.Issue(context.Background(), auth.Claims{DatabaseID: dbID, Access: "rw"}, time.Hour)
	if err != nil {
		f.t.Fatal(err)
	}
	return tok
}

const pipeline = `{"baton":null,"requests":[{"type":"execute","stmt":{"sql":"SELECT 1"}},{"type":"close"}]}`

func (f *fixture) post(path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", path, strings.NewReader(pipeline))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	return rec
}

func TestClientHappyPath(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	rec := f.post("/db/abc/v3/pipeline", f.token("abc"))
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("body: %s", rec.Body)
	}
	if _, err := os.Stat(filepath.Join(f.dataDir, "dbs", "abc", "data.db")); err != nil {
		t.Fatal(err)
	}
}

func TestClientBaseDomain(t *testing.T) {
	f := newFixture(t)
	f.s.cfg.BaseDomain = "db.example.com"
	f.createDB("abc")
	req := httptest.NewRequest("POST", "/v2/pipeline", strings.NewReader(pipeline))
	req.Host = "ABC.db.example.com:443"
	req.Header.Set("Authorization", "bearer "+f.token("abc"))
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
}

func TestClientNoToken(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	if rec := f.post("/db/abc/v3/pipeline", ""); rec.Code != 401 {
		t.Fatalf("status %d", rec.Code)
	}
	req := httptest.NewRequest("POST", "/db/abc/v3/pipeline", strings.NewReader(pipeline))
	req.Header.Set("Authorization", "Basic "+f.token("abc"))
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatalf("basic scheme: status %d", rec.Code)
	}
}

func TestClientTokenForOtherDB(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	f.createDB("other")
	rec := f.post("/db/abc/v3/pipeline", f.token("other"))
	if rec.Code != 404 || strings.TrimSpace(rec.Body.String()) != `{"error":"database not found"}` {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
}

func TestClientAuthBeforeLookup(t *testing.T) {
	f := newFixture(t)
	f.createDB("a")
	err := f.s.store.CreateDatabase(context.Background(), meta.Database{ID: "b", TenantID: "t2", CreatedAt: time.Now(), MaxSizeBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, path, tok string
		code            int
	}{
		{"unknown id, bad token", "/db/nope/v3/pipeline", "garbage", 401},
		{"existing id, bad token", "/db/a/v3/pipeline", "garbage", 401},
		{"unknown id, valid token", "/db/nope/v3/pipeline", f.token("a"), 404},
		{"existing id, token for another db", "/db/b/v3/pipeline", f.token("a"), 404},
	} {
		rec := f.post(c.path, c.tok)
		if rec.Code != c.code {
			t.Fatalf("%s: status %d: %s", c.name, rec.Code, rec.Body)
		}
		if c.code == 404 && strings.TrimSpace(rec.Body.String()) != `{"error":"database not found"}` {
			t.Fatalf("%s: body %s", c.name, rec.Body)
		}
	}
}

func TestClientDeletedDB(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	if err := f.s.store.DeleteDatabase(context.Background(), "abc", time.Now()); err != nil {
		t.Fatal(err)
	}
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 404 {
		t.Fatalf("status %d", rec.Code)
	}
}

func TestClientUnknownDBCreatesNoDirectory(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	for _, p := range []string{"/db/ghost/v3/pipeline", "/db/../ghost/v3/pipeline", "/v3/pipeline"} {
		if rec := f.post(p, tok); rec.Code != 404 {
			t.Fatalf("%s: status %d", p, rec.Code)
		}
	}
	if _, err := os.Stat(filepath.Join(f.dataDir, "dbs", "ghost")); !os.IsNotExist(err) {
		t.Fatalf("directory exists or unexpected error: %v", err)
	}
}

func TestAdminSeparateFromClient(t *testing.T) {
	f := newFixture(t)
	req := httptest.NewRequest("GET", "/v1/databases", nil)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	rec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("admin status %d: %s", rec.Code, rec.Body)
	}
	rec = httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	if rec.Code != 404 {
		t.Fatalf("client listener served admin route: %d", rec.Code)
	}
}

func TestKeyPersistsAcrossRestart(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	cfg := f.s.cfg
	f.s.closeResources()
	s2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.closeResources()
	f.s = s2
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
}

func TestRunShutsDownOnCancel(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.s.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
}

func TestClientServerTimeouts(t *testing.T) {
	f := newFixture(t)
	if f.s.client.ReadTimeout != 30*time.Second || f.s.client.IdleTimeout != 120*time.Second || f.s.client.ReadHeaderTimeout != 10*time.Second {
		t.Fatalf("read=%v idle=%v header=%v", f.s.client.ReadTimeout, f.s.client.IdleTimeout, f.s.client.ReadHeaderTimeout)
	}
}

func TestMaxPageCount(t *testing.T) {
	for _, tc := range []struct {
		size int64
		want uint32
	}{
		{0, 0}, {-5, 0}, {1, 1}, {4095, 1}, {4096, 1}, {8192, 2}, {1 << 30, 1 << 18}, {math.MaxInt64, math.MaxUint32},
	} {
		if got := maxPageCount(tc.size); got != tc.want {
			t.Errorf("maxPageCount(%d) = %d, want %d", tc.size, got, tc.want)
		}
	}
}

func (f *fixture) adminDelete(path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("DELETE", path, nil)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	rec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(rec, req)
	return rec
}

func TestClientRevokedTokenAfterUse(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(tok, ".")[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims struct {
		JTI string `json:"jti"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.JTI == "" {
		t.Fatalf("jti: %q %v", claims.JTI, err)
	}
	if rec := f.adminDelete("/v1/tokens/" + claims.JTI); rec.Code/100 != 2 {
		t.Fatalf("revoke status %d: %s", rec.Code, rec.Body)
	}
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401: %s", rec.Code, rec.Body)
	}
}

func TestClientDeletedDBAfterUse(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if rec := f.adminDelete("/v1/databases/abc"); rec.Code/100 != 2 {
		t.Fatalf("delete status %d: %s", rec.Code, rec.Body)
	}
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != http.StatusNotFound {
		t.Fatalf("status %d, want 404: %s", rec.Code, rec.Body)
	}
}

func TestDatabaseCloseRequestsTrim(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	if f.s.trimmer.Pending() {
		t.Fatal("trim pending before any database closed")
	}
	if err := f.s.manager.Remove("abc"); err != nil {
		t.Fatal(err)
	}
	if !f.s.trimmer.Pending() {
		t.Fatal("closing a database did not request a trim")
	}
}
