package server

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	cfg := fixtureConfig(t, mod)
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

// fixtureConfig returns the config newFixtureWith starts a server with, and
// writes its signing key.
func fixtureConfig(t *testing.T, mod func(*config.Config)) config.Config {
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
	writeTestKey(t, cfg.KeyFile)
	return cfg
}

// writeTestKey creates the signing key at path unless one exists: the server
// refuses to start without it.
func writeTestKey(t *testing.T, path string) {
	t.Helper()
	k, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.WritePrivateKey(path, k); err != nil && !errors.Is(err, fs.ErrExist) {
		t.Fatal(err)
	}
}

func TestNewRequiresKeyFile(t *testing.T) {
	for name, explicit := range map[string]bool{"default path": false, "explicit path": true} {
		t.Run(name, func(t *testing.T) {
			cfg := engineCfg(t, "sqlite", enginetest.LibPath(t, "sqlite"))
			path := filepath.Join(cfg.DataDir, "token-key.pem")
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			cfg.KeyFile = ""
			if explicit {
				path = filepath.Join(t.TempDir(), "signing.pem")
				cfg.KeyFile = path
			}
			s, err := New(cfg)
			if err == nil {
				s.closeResources()
				t.Fatal("New succeeded without a key file")
			}
			for _, want := range []string{path, "sqlite-server token-key --key-file " + path} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
			if _, statErr := os.Stat(path); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("key file was created: %v", statErr)
			}
		})
	}
}

func TestNewRejectsUnreadableKeyFile(t *testing.T) {
	cfg := engineCfg(t, "sqlite", enginetest.LibPath(t, "sqlite"))
	if err := os.WriteFile(cfg.KeyFile, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg)
	if err == nil {
		s.closeResources()
		t.Fatal("New accepted a malformed key file")
	}
	if !strings.Contains(err.Error(), cfg.KeyFile) {
		t.Errorf("error %q does not name the key file", err)
	}
}

func TestNewRejectsWrongKeyType(t *testing.T) {
	cfg := engineCfg(t, "sqlite", enginetest.LibPath(t, "sqlite"))
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	if err := os.WriteFile(cfg.KeyFile, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg)
	if err == nil {
		s.closeResources()
		t.Fatal("New accepted a non-Ed25519 key")
	}
	if !strings.Contains(err.Error(), cfg.KeyFile) || !strings.Contains(err.Error(), "Ed25519") {
		t.Errorf("error %q should name the file and Ed25519", err)
	}
}

func TestNewMissingKeyCreatesNothing(t *testing.T) {
	cfg := engineCfg(t, "sqlite", enginetest.LibPath(t, "sqlite"))
	cfg.DataDir = filepath.Join(t.TempDir(), "fresh")
	cfg.KeyFile = filepath.Join(cfg.DataDir, "token-key.pem")
	if s, err := New(cfg); err == nil {
		s.closeResources()
		t.Fatal("New succeeded without a key file")
	}
	if _, err := os.Stat(cfg.DataDir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("data dir was created: %v", err)
	}
}

func TestNewUnreadableKeyHint(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any file")
	}
	cfg := engineCfg(t, "sqlite", enginetest.LibPath(t, "sqlite"))
	if err := os.Chmod(cfg.KeyFile, 0); err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg)
	if err == nil {
		s.closeResources()
		t.Fatal("New read an unreadable key")
	}
	if !strings.Contains(err.Error(), "0640") || !strings.Contains(err.Error(), "sqlite-server") {
		t.Errorf("error %q lacks the ownership hint", err)
	}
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

func (f *fixture) get(method, path string) *httptest.ResponseRecorder {
	f.t.Helper()
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	return rec
}

func checkPlain(t *testing.T, rec *httptest.ResponseRecorder, code int, body string) {
	t.Helper()
	if rec.Code != code || rec.Body.String() != body {
		t.Fatalf("got %d %q, want %d %q", rec.Code, rec.Body, code, body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; charset=utf-8" {
		t.Fatalf("Content-Type %q", ct)
	}
}

func checkJSON(t *testing.T, rec *httptest.ResponseRecorder, code int, body string) {
	t.Helper()
	if rec.Code != code || strings.TrimSpace(rec.Body.String()) != body {
		t.Fatalf("got %d %q, want %d %q", rec.Code, rec.Body, code, body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type %q", ct)
	}
}

func (f *fixture) startServe() (cancel func(), done chan error, addr string) {
	f.t.Helper()
	cl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		f.t.Fatal(err)
	}
	al, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		f.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() { done <- f.s.Serve(ctx, cl, al) }()
	return cancel, done, cl.Addr().String()
}

func waitReady(t *testing.T, s *Server, want bool, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for s.ready.Load() != want {
		if time.Now().After(deadline) {
			t.Fatalf("ready did not become %v", want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHealthz(t *testing.T) {
	f := newFixture(t)
	checkPlain(t, f.get("GET", "/healthz"), 200, "ok")
	cancel, done, _ := f.startServe()
	waitReady(t, f.s, true, 5*time.Second)
	checkPlain(t, f.get("GET", "/healthz"), 200, "ok")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	checkPlain(t, f.get("GET", "/healthz"), 200, "ok")
}

func TestReadyz(t *testing.T) {
	f := newFixtureWith(t, func(c *config.Config) { c.ShutdownTimeout = 4 * time.Second })
	checkPlain(t, f.get("GET", "/readyz"), 503, "not ready")
	f.createDB("abc")
	inFlight := make(chan struct{})
	var once sync.Once
	next := f.s.client.Handler
	f.s.client.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pipeline") {
			once.Do(func() { close(inFlight) })
		}
		next.ServeHTTP(w, r)
	})
	cancel, done, addr := f.startServe()
	waitReady(t, f.s, true, 5*time.Second)
	checkJSON(t, f.get("GET", "/readyz"), 200, `{"status":"ok"}`)

	// An in-flight request with an unfinished body keeps the drain waiting.
	pr, pw := io.Pipe()
	defer pw.Close()
	req, err := http.NewRequest("POST", "http://"+addr+"/db/abc/v3/pipeline", pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token("abc"))
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	go pw.Write([]byte(`{"baton":`))
	select {
	case <-inFlight:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not reach the handler")
	}

	cancel()
	// The drain lasts ShutdownTimeout/2 (2s) while the request stays open.
	waitReady(t, f.s, false, 1500*time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("Serve returned during drain: %v", err)
	default:
	}
	checkPlain(t, f.get("GET", "/readyz"), 503, "not ready")

	pw.CloseWithError(io.ErrUnexpectedEOF)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	<-reqDone
	checkPlain(t, f.get("GET", "/readyz"), 503, "not ready")
}

func TestHealthNeedsNoDatabase(t *testing.T) {
	f := newFixture(t)
	checkPlain(t, f.get("GET", "/healthz"), 200, "ok")
	if rec := f.get("GET", "/db/x/healthz"); rec.Code != 401 {
		t.Fatalf("/db/x/healthz: status %d, want 401", rec.Code)
	}
	for _, p := range []string{"/healthz", "/readyz"} {
		rec := f.get("POST", p)
		if rec.Code != 405 {
			t.Fatalf("POST %s: status %d, want 405", p, rec.Code)
		}
		if a := rec.Header().Get("Allow"); a != "GET, HEAD" {
			t.Fatalf("POST %s: Allow %q", p, a)
		}
	}
}

func TestHealthHead(t *testing.T) {
	f := newFixture(t)
	rec := f.get("HEAD", "/healthz")
	if rec.Code != 200 || rec.Body.Len() != 0 {
		t.Fatalf("HEAD /healthz: %d %q", rec.Code, rec.Body)
	}
}

func (f *fixture) scrape() string {
	f.t.Helper()
	rec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		f.t.Fatalf("/metrics: status %d", rec.Code)
	}
	return rec.Body.String()
}

func TestRequestMetrics(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	if rec := f.post("/db/abc/v3/pipeline", f.token("abc")); rec.Code != 200 {
		t.Fatalf("pipeline status %d", rec.Code)
	}
	if rec := f.post("/db/abc/v3/pipeline", ""); rec.Code != 401 {
		t.Fatalf("unauthenticated pipeline status %d", rec.Code)
	}
	if rec := f.get("GET", "/healthz"); rec.Code != 200 {
		t.Fatalf("healthz status %d", rec.Code)
	}
	if rec := f.get("GET", "/nope"); rec.Code != 404 {
		t.Fatalf("status %d", rec.Code)
	}
	areq := httptest.NewRequest("GET", "/v1/databases", nil)
	areq.Header.Set("Authorization", "Bearer "+f.s.cfg.AdminToken)
	arec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(arec, areq)
	if arec.Code != 200 {
		t.Fatalf("admin status %d", arec.Code)
	}
	body := f.scrape()
	for _, want := range []string{
		`sqlite_server_http_requests_total{class="pipeline",code="200"} 1`,
		`sqlite_server_http_requests_total{class="pipeline",code="401"} 1`,
		`sqlite_server_http_requests_total{class="health",code="200"} 1`,
		`sqlite_server_http_requests_total{class="other",code="404"} 1`,
		`sqlite_server_http_requests_total{class="admin",code="200"} 1`,
		`sqlite_server_http_request_duration_seconds_count{class="pipeline"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
}

func TestMetricsRequestsNotCounted(t *testing.T) {
	f := newFixture(t)
	f.scrape()
	body := f.scrape()
	if strings.Contains(body, `class="admin"`) || strings.Contains(body, "/metrics") {
		t.Fatalf("scrapes were counted:\n%s", body)
	}
}

func TestMetricsHaveNoDatabaseLabels(t *testing.T) {
	f := newFixture(t)
	ids := []string{"dbalpha1", "dbbravo2"}
	for _, id := range ids {
		f.createDB(id)
		if rec := f.post("/db/"+id+"/v3/pipeline", f.token(id)); rec.Code != 200 {
			t.Fatalf("%s status %d", id, rec.Code)
		}
	}
	body := f.scrape()
	for _, id := range ids {
		if strings.Contains(body, id) {
			t.Fatalf("/metrics mentions %s", id)
		}
	}
}

func TestCursorStreamsThroughMetrics(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	cancel, done, addr := f.startServe()
	defer func() { cancel(); <-done }()
	body := `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}},{"stmt":{"sql":"WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<2000000) SELECT count(*) FROM c"}}]}}`
	req, _ := http.NewRequest("POST", "http://"+addr+"/db/abc/v3/cursor", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+f.token("abc"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	br := bufio.NewReader(resp.Body)
	start := time.Now()
	var line string
	for range 2 { // the cursor header, then the first entry
		if line, err = br.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.Contains(line, "step_begin") {
		t.Fatalf("first entry %q", line)
	}
	first := time.Since(start)
	io.Copy(io.Discard, br)
	total := time.Since(start)
	// If the response were buffered, the first entry would arrive with the
	// last one; streamed, it arrives well before the slow second statement ends.
	if first*2 > total {
		t.Fatalf("first entry after %v of %v: the response was not streamed", first, total)
	}
}

// series returns the value of the series named exactly s (with its labels,
// as written in the exposition format), and whether it is present.
func series(body, s string) (float64, bool) {
	for _, line := range strings.Split(body, "\n") {
		if v, ok := strings.CutPrefix(line, s+" "); ok {
			var f float64
			if _, err := fmt.Sscan(v, &f); err == nil {
				return f, true
			}
		}
	}
	return 0, false
}

func (f *fixture) pipelineSQL(id, tok, baton string, closeStream bool, stmts ...string) *httptest.ResponseRecorder {
	f.t.Helper()
	var reqs []string
	for _, q := range stmts {
		reqs = append(reqs, fmt.Sprintf(`{"type":"execute","stmt":{"sql":%q}}`, q))
	}
	if closeStream {
		reqs = append(reqs, `{"type":"close"}`)
	}
	b := "null"
	if baton != "" {
		b = strconv.Quote(baton)
	}
	req := httptest.NewRequest("POST", "/db/"+id+"/v3/pipeline", strings.NewReader(`{"baton":`+b+`,"requests":[`+strings.Join(reqs, ",")+`]}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		f.t.Fatalf("%v: status %d: %s", stmts, rec.Code, rec.Body)
	}
	return rec
}

// contendWrite makes one writer wait on the write gate of id behind an open
// write transaction. A writer that reaches the gate only after the commit
// does not wait, so it retries until the wait is counted.
func (f *fixture) contendWrite(id, tok string) {
	f.t.Helper()
	const waits = "sqlite_server_write_wait_seconds_count"
	start, _ := series(f.scrape(), waits)
	for range 5 {
		var open struct{ Baton string }
		if err := json.Unmarshal(f.pipelineSQL(id, tok, "", false, "BEGIN IMMEDIATE", "INSERT INTO t VALUES (1)").Body.Bytes(), &open); err != nil || open.Baton == "" {
			f.t.Fatalf("no baton: %v", err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			f.pipelineSQL(id, tok, "", true, "INSERT INTO t VALUES (2)")
		}()
		time.Sleep(100 * time.Millisecond)
		f.pipelineSQL(id, tok, open.Baton, true, "COMMIT")
		<-done
		if n, _ := series(f.scrape(), waits); n > start {
			return
		}
	}
	f.t.Fatal("no write waited on the gate")
}

func TestComponentMetrics(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.createDB("other")
	tok := f.token("abc")
	before := f.scrape()

	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.contendWrite("abc", tok)

	f.s.limiter = newDBLimiter(1)
	f.s.slotWait = 50 * time.Millisecond
	release, ok := f.s.limiter.acquire(context.Background(), "abc", time.Second)
	if !ok {
		t.Fatal("acquire")
	}
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 503 {
		t.Fatalf("full limiter: status %d", rec.Code)
	}
	release()

	if rec := f.post("/db/abc/v3/pipeline", "garbage"); rec.Code != 401 {
		t.Fatalf("bad token: status %d", rec.Code)
	}
	if rec := f.post("/db/abc/v3/pipeline", ""); rec.Code != 401 {
		t.Fatalf("no token: status %d", rec.Code)
	}
	if rec := f.post("/db/abc/v3/pipeline", f.token("other")); rec.Code != 404 {
		t.Fatalf("token for another database: status %d", rec.Code)
	}
	past := &auth.Issuer{Key: f.issuer.Key, Store: f.s.store, Now: func() time.Time { return time.Now().Add(-2 * time.Hour) }}
	expired, _, err := past.Issue(context.Background(), auth.Claims{DatabaseID: "abc", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if rec := f.post("/db/abc/v3/pipeline", expired); rec.Code != 401 {
		t.Fatalf("expired token: status %d", rec.Code)
	}
	revoked, jti, err := f.issuer.Issue(context.Background(), auth.Claims{DatabaseID: "abc", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.store.RevokeToken(context.Background(), jti, time.Now()); err != nil {
		t.Fatal(err)
	}
	if rec := f.post("/db/abc/v3/pipeline", revoked); rec.Code != 401 {
		t.Fatalf("revoked token: status %d", rec.Code)
	}

	if rec := f.admin("PATCH", "/v1/databases/abc", `{"rows_written_quota":1}`); rec.Code != 200 {
		t.Fatalf("patch: %d %s", rec.Code, rec.Body)
	}
	if rec := f.pipelineSQL("abc", tok, "", true, "INSERT INTO t VALUES (3)"); !strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
		t.Fatalf("write over quota not blocked: %s", rec.Body)
	}

	f.waitSynced("abc")
	if err := f.s.meter.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := f.s.metaBackup.Final(context.Background()); err != nil {
		t.Fatal(err)
	}
	open := f.scrape()
	if err := f.s.manager.Remove("abc"); err != nil {
		t.Fatal(err)
	}
	after := f.scrape()

	type change struct {
		series string
		from   string // scrape the change is measured from: before or open
		atLeast,
		atMost float64
	}
	inf := math.Inf(1)
	for _, c := range []change{
		{"sqlite_server_databases_open", "before", 1, 1},
		{"sqlite_server_database_opens_total", "before", 1, 1},
		{"sqlite_server_connections_opened_total", "before", 2, inf},
		{"sqlite_server_connections_idle", "before", 1, inf},
		{"sqlite_server_write_wait_seconds_count", "before", 1, inf},
		{"sqlite_server_write_wait_timeouts_total", "before", 0, 0},
		{`sqlite_server_concurrency_rejections_total{scope="database"}`, "before", 1, 1},
		{`sqlite_server_concurrency_rejections_total{scope="tenant"}`, "before", 0, 0},
		{`sqlite_server_auth_failures_total{reason="invalid"}`, "before", 2, 2},
		{`sqlite_server_auth_failures_total{reason="expired"}`, "before", 1, 1},
		{`sqlite_server_auth_failures_total{reason="revoked"}`, "before", 1, 1},
		{`sqlite_server_auth_failures_total{reason="forbidden"}`, "before", 1, 1},
		{`sqlite_server_quota_rejections_total{kind="write"}`, "before", 1, 1},
		{`sqlite_server_quota_rejections_total{kind="read"}`, "before", 0, 0},
		{"sqlite_server_backup_syncs_total", "before", 1, inf},
		{"sqlite_server_backup_sync_failures_total", "before", 0, 0},
		{"sqlite_server_backup_sync_duration_seconds_count", "before", 1, inf},
		{"sqlite_server_backup_states_queued", "before", 0, 0},
		{"sqlite_server_backup_manifests_pending", "before", 0, 0},
		{"sqlite_server_usage_flushes_total", "before", 1, 1},
		{"sqlite_server_usage_flush_failures_total", "before", 0, 0},
		{"sqlite_server_usage_publish_failures_total", "before", 0, 0},
		{"sqlite_server_databases_open", "open", -1, -1},
		{"sqlite_server_database_closes_total", "open", 1, 1},
		{"sqlite_server_database_evictions_total", "open", 0, 0},
	} {
		base := before
		if c.from == "open" {
			base = open
		}
		end := open
		if c.from == "open" {
			end = after
		}
		v0, ok0 := series(base, c.series)
		v1, ok1 := series(end, c.series)
		if !ok0 || !ok1 {
			t.Errorf("%s missing", c.series)
			continue
		}
		if d := v1 - v0; d < c.atLeast || d > c.atMost {
			t.Errorf("%s changed by %v, want [%v, %v]", c.series, d, c.atLeast, c.atMost)
		}
	}
	v0, _ := series(before, "sqlite_server_meta_backup_last_success_timestamp_seconds")
	v1, _ := series(open, "sqlite_server_meta_backup_last_success_timestamp_seconds")
	if v0 != 0 || v1 < float64(time.Now().Add(-time.Minute).Unix()) {
		t.Errorf("meta backup last success %v -> %v", v0, v1)
	}
}

func TestBackupMetricsOnlyWithBackups(t *testing.T) {
	body := newFixture(t).scrape()
	for _, name := range []string{"sqlite_server_backup_", "sqlite_server_meta_backup_"} {
		if strings.Contains(body, name) {
			t.Errorf("%s* exported with backups disabled", name)
		}
	}
	if !strings.Contains(body, "sqlite_server_databases_open ") {
		t.Error("component metrics missing")
	}
}

func TestMetricsStayBoundedAfterChurn(t *testing.T) {
	f := newFixture(t)
	churn := func(from, to int) int {
		t.Helper()
		for i := from; i < to; i++ {
			id := fmt.Sprintf("churn%03d", i)
			f.createDB(id)
			if rec := f.post("/db/"+id+"/v3/pipeline", f.token(id)); rec.Code != 200 {
				t.Fatalf("%s: status %d", id, rec.Code)
			}
			if err := f.s.manager.Remove(id); err != nil {
				t.Fatal(err)
			}
		}
		n := 0
		for _, line := range strings.Split(f.scrape(), "\n") {
			if strings.HasPrefix(line, "sqlite_server_") {
				n++
			}
		}
		return n
	}
	one := churn(0, 1)
	if all := churn(1, 200); all != one {
		t.Fatalf("%d sqlite_server_ lines after 200 databases, %d after 1", all, one)
	}
}

func servePanicking(t *testing.T, h http.Handler, method, path string) (recovered any) {
	t.Helper()
	defer func() { recovered = recover() }()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, nil))
	return nil
}

func TestPanickingRequestsAreCounted(t *testing.T) {
	f := newFixture(t)
	abort := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) })
	partial := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		panic("boom")
	})
	flushed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NewResponseController(w).Flush()
		panic("boom")
	})
	for _, c := range []struct {
		h    http.Handler
		want any
	}{
		{f.s.instrumentClient(abort), http.ErrAbortHandler},
		{f.s.instrumentClient(partial), "boom"},
		{f.s.instrumentAdmin(abort), http.ErrAbortHandler},
		{f.s.instrumentAdmin(partial), "boom"},
		{f.s.instrumentClient(flushed), "boom"},
	} {
		if got := servePanicking(t, c.h, "GET", "/x"); got != c.want {
			t.Fatalf("recovered %v, want %v", got, c.want)
		}
	}
	body := f.scrape()
	for _, want := range []string{
		`sqlite_server_http_requests_total{class="other",code="500"} 1`,
		`sqlite_server_http_requests_total{class="other",code="418"} 1`,
		`sqlite_server_http_requests_total{class="other",code="200"} 1`,
		`sqlite_server_http_requests_total{class="admin",code="500"} 1`,
		`sqlite_server_http_requests_total{class="admin",code="418"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
}

func TestNonGetMetricsIsCountedAsAdmin(t *testing.T) {
	f := newFixture(t)
	rec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(rec, httptest.NewRequest("POST", "/metrics", nil))
	if rec.Code != 401 {
		t.Fatalf("POST /metrics status %d, want 401", rec.Code)
	}
	if body := f.scrape(); !strings.Contains(body, `sqlite_server_http_requests_total{class="admin",code="401"} 1`) {
		t.Fatalf("POST /metrics not counted:\n%s", body)
	}
}

func TestTieringMetrics(t *testing.T) {
	f := newColdFixture(t, nil)
	f.offloadedDB("abc", 2)
	for _, c := range []struct {
		series string
		want   float64
	}{
		{"sqlite_server_offloads_total", 1},
		{"sqlite_server_offload_failures_total", 0},
		{"sqlite_server_cold_starts_total", 0},
		{"sqlite_server_databases_offloaded", 1},
		{"sqlite_server_databases_owned", 1},
	} {
		if v, ok := series(f.scrape(), c.series); !ok || v != c.want {
			t.Errorf("%s = %v (present %v), want %v", c.series, v, ok, c.want)
		}
	}
	if n := f.count("abc"); n != 2 {
		t.Fatalf("rows after cold start = %d", n)
	}
	// The counts were cached by the scrape above; refresh them.
	old := ownedCountTTL
	ownedCountTTL = 0
	t.Cleanup(func() { ownedCountTTL = old })
	body := f.scrape()
	for _, c := range []struct {
		series string
		want   float64
	}{
		{"sqlite_server_offloads_total", 1},
		{"sqlite_server_databases_offloaded", 0},
		{"sqlite_server_databases_owned", 1},
		{"sqlite_server_cold_starts_total", 1},
		{"sqlite_server_cold_start_failures_total", 0},
		{"sqlite_server_cold_start_refusals_total", 0},
		{"sqlite_server_cold_start_duration_seconds_count", 1},
		{"sqlite_server_backup_snapshot_failures_total", 0},
		{"sqlite_server_writes_refused_backup_total", 0},
	} {
		if v, ok := series(body, c.series); !ok || v != c.want {
			t.Errorf("%s = %v (present %v), want %v", c.series, v, ok, c.want)
		}
	}
	if _, ok := series(body, "sqlite_server_oldest_unsynced_write_age_seconds"); !ok {
		t.Error("oldest unsynced gauge missing")
	}
	if !strings.Contains(body, `sqlite_server_cold_start_duration_seconds_bucket{le="0.05"}`) {
		t.Error("cold start histogram buckets missing")
	}
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "sqlite_server_") && (strings.Contains(line, `db="`) || strings.Contains(line, `tenant="`)) {
			t.Errorf("per-database series: %s", line)
		}
	}
}
