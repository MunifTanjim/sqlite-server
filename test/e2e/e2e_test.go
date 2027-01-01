//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/tursodatabase/libsql-client-go/libsql"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/server"
)

const adminToken = "e2e-admin-token-0123456789abcdef0123456789"

type env struct {
	client string // host:port
	admin  string
	// keyFile is the token signing key, dataDir the data directory.
	keyFile, dataDir string
	// stop shuts the server down and waits for it; later calls do nothing.
	stop func()
}

// e2eEngine returns the sqlite engine and its library (same lookup as
// enginetest.LibPath). A missing library fails the run.
func e2eEngine(t testing.TB) (string, string) {
	t.Helper()
	lib := enginetest.FindLib("sqlite")
	if lib == "" {
		t.Fatal("sqlite engine library missing; run `make engine`")
	}
	return "sqlite", lib
}

func startServer(t *testing.T) *env { return startServerWith(t, nil) }

func startServerWith(t *testing.T, mod func(*config.Config)) *env {
	t.Helper()
	dir := t.TempDir()
	engineName, engineLib := e2eEngine(t)
	t.Logf("e2e engine: %s", engineName)
	keyFile := filepath.Join(dir, "token-key.pem")
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.WritePrivateKey(keyFile, key); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Listen:           "127.0.0.1:0",
		AdminListen:      "127.0.0.1:0",
		DataDir:          dir,
		AdminToken:       adminToken,
		KeyFile:          keyFile,
		IdleTimeout:      time.Minute,
		StreamTimeout:    10 * time.Second,
		ShutdownTimeout:  5 * time.Second,
		MaxRequestBytes:  10 << 20,
		MaxResponseBytes: 10 << 20,
		Engine:           engineName,
		EngineLib:        engineLib,
	}
	if mod != nil {
		mod(&cfg)
	}
	s, err := server.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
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
	go func() { done <- s.Serve(ctx, cl, al) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("serve: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return &env{client: cl.Addr().String(), admin: al.Addr().String(), keyFile: cfg.KeyFile, dataDir: cfg.DataDir, stop: stop}
}

func (e *env) adminPost(t *testing.T, path string, body any) map[string]any {
	t.Helper()
	b, _ := json.Marshal(body)
	req, err := http.NewRequest("POST", "http://"+e.admin+path, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.StatusCode != 201 {
		t.Fatalf("POST %s: status %d: %v", path, resp.StatusCode, out)
	}
	return out
}

func (e *env) createDB(t *testing.T, id string, maxSize int64) {
	t.Helper()
	e.adminPost(t, "/v1/databases", map[string]any{"id": id, "tenant_id": "t1", "max_size_bytes": maxSize})
}

func (e *env) token(t *testing.T, db, access string) string {
	t.Helper()
	out := e.adminPost(t, "/v1/tokens", map[string]any{"database_id": db, "access": access, "expires_in_seconds": 3600})
	return out["token"].(string)
}

func (e *env) open(t *testing.T, db, token string) *sql.DB {
	t.Helper()
	d, err := sql.Open("libsql", fmt.Sprintf("http://%s/db/%s?authToken=%s", e.client, db, token))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func count(t *testing.T, d *sql.DB, q string) int {
	t.Helper()
	var n int
	if err := d.QueryRow(q).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func TestGoClient(t *testing.T) {
	e := startServer(t)
	e.createDB(t, "godb", 1<<30)
	e.createDB(t, "other", 1<<30)
	rw := e.token(t, "godb", "rw")
	ro := e.token(t, "godb", "ro")
	otherTok := e.token(t, "other", "rw")
	d := e.open(t, "godb", rw)
	ctx := context.Background()

	t.Run("basic", func(t *testing.T) {
		if _, err := d.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Exec("INSERT INTO t (id, name) VALUES (?, ?)", 1, "alice"); err != nil {
			t.Fatal(err)
		}
		var name string
		if err := d.QueryRow("SELECT name FROM t WHERE id = ?", 1).Scan(&name); err != nil {
			t.Fatal(err)
		}
		if name != "alice" {
			t.Fatalf("name %q", name)
		}
	})

	t.Run("transaction commit and rollback", func(t *testing.T) {
		tx, err := d.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO t (id, name) VALUES (2, 'bob')"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if n := count(t, d, "SELECT COUNT(*) FROM t"); n != 2 {
			t.Fatalf("after commit: %d rows", n)
		}
		tx, err = d.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO t (id, name) VALUES (3, 'carol')"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if n := count(t, d, "SELECT COUNT(*) FROM t"); n != 2 {
			t.Fatalf("after rollback: %d rows", n)
		}
	})

	t.Run("read-only token", func(t *testing.T) {
		rod := e.open(t, "godb", ro)
		if n := count(t, rod, "SELECT COUNT(*) FROM t"); n != 2 {
			t.Fatalf("ro select: %d rows", n)
		}
		_, err := rod.Exec("INSERT INTO t (id, name) VALUES (9, 'x')")
		// The Go client reports only the error message, not the code.
		if err == nil || !(strings.Contains(err.Error(), "readonly") || strings.Contains(err.Error(), "query_only mode")) {
			t.Fatalf("want read-only error, got %v", err)
		}
		if n := count(t, d, "SELECT COUNT(*) FROM t"); n != 2 {
			t.Fatalf("rows after ro insert: %d", n)
		}
	})

	t.Run("token for another database", func(t *testing.T) {
		bad := e.open(t, "godb", otherTok)
		_, err := bad.Exec("SELECT 1")
		if err == nil || !strings.Contains(err.Error(), "404") || !strings.Contains(err.Error(), "database not found") {
			t.Fatalf("want 404 database not found, got %v", err)
		}
	})

	t.Run("VACUUM INTO blocked", func(t *testing.T) {
		escape := filepath.Join(t.TempDir(), "e2e-escape.db")
		_, err := d.Exec(fmt.Sprintf("VACUUM INTO '%s'", escape))
		// The Go client reports only the error message, not the code.
		if err == nil || !strings.Contains(err.Error(), "not allowed") {
			t.Fatalf("want 'not allowed' error, got %v", err)
		}
		body := fmt.Sprintf(`{"requests":[{"type":"execute","stmt":{"sql":"VACUUM INTO '%s'"}},{"type":"close"}]}`, escape)
		req, err := http.NewRequest("POST", "http://"+e.client+"/db/godb/v2/pipeline", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+rw)
		resp, herr := http.DefaultClient.Do(req)
		if herr != nil {
			t.Fatal(herr)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if !strings.Contains(string(raw), `"BLOCKED"`) {
			t.Fatalf("want BLOCKED code in response, got %s", raw)
		}
		if _, statErr := os.Stat(escape); statErr == nil {
			t.Fatal("file was created outside the data dir")
		}
	})
}

func TestGoClientSizeLimit(t *testing.T) {
	e := startServer(t)
	e.createDB(t, "small", 65536)
	d := e.open(t, "small", e.token(t, "small", "rw"))
	if _, err := d.Exec("CREATE TABLE blobs (b BLOB)"); err != nil {
		t.Fatal(err)
	}
	var lastErr error
	for i := 0; i < 200; i++ {
		if _, lastErr = d.Exec("INSERT INTO blobs VALUES (zeroblob(4096))"); lastErr != nil {
			break
		}
	}
	if lastErr == nil {
		t.Fatal("size limit never reached")
	}
	if !strings.Contains(strings.ToLower(lastErr.Error()), "full") {
		t.Fatalf("want a 'full' error, got %v", lastErr)
	}
}

func TestNodeClients(t *testing.T) {
	if os.Getenv("E2E_NODE") != "1" {
		t.Skip("set E2E_NODE=1 to run the Node client tests (requires docker)")
	}
	e := startServer(t)
	e.createDB(t, "nodedb", 1<<30)
	rw := e.token(t, "nodedb", "rw")
	ro := e.token(t, "nodedb", "ro")
	var mu sync.Mutex
	seen := map[string]bool{}
	target, _ := url.Parse("http://" + e.client)
	proxy := httputil.NewSingleHostReverseProxy(target)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.Method+" "+r.URL.Path] = true
		mu.Unlock()
		proxy.ServeHTTP(w, r)
	}))
	defer front.Close()
	_, port, _ := net.SplitHostPort(front.Listener.Addr().String())
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("docker", "run", "--rm", "--network", "host",
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "-e", "HOME=/tmp",
		"-e", "URL=http://127.0.0.1:"+port+"/db/nodedb/", "-e", "TOKEN="+rw, "-e", "RO_TOKEN="+ro,
		"-v", filepath.Join(wd, "node")+":/app", "-w", "/app",
		"node:22", "sh", "-c", "npm ci && node compat.mjs")
	out, err := cmd.CombinedOutput()
	t.Logf("node output:\n%s", out)
	if err != nil {
		t.Fatalf("node compat: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	// @libsql/client uses v2; @tursodatabase/serverless uses v3.
	for _, want := range []string{"POST /db/nodedb/v2/pipeline", "POST /db/nodedb/v3/pipeline", "POST /db/nodedb/v3/cursor"} {
		if !seen[want] {
			t.Errorf("no %q request seen; got %v", want, seen)
		}
	}
}

func (e *env) adminDo(t *testing.T, method, path string, body any) map[string]any {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, "http://"+e.admin+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("%s %s: status %d: %v", method, path, resp.StatusCode, out)
	}
	return out
}

func TestMetering(t *testing.T) {
	sinkFile := filepath.Join(t.TempDir(), "usage.jsonl")
	e := startServerWith(t, func(c *config.Config) { c.UsageSink = "file:" + sinkFile })
	e.createDB(t, "meterdb", 1<<30)
	d := e.open(t, "meterdb", e.token(t, "meterdb", "rw"))

	if _, err := d.Exec("CREATE TABLE t(x)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if _, err := d.Exec("INSERT INTO t VALUES (?)", i); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, d, "SELECT count(*) FROM t"); n != 100 {
		t.Fatalf("count = %d", n)
	}

	u := e.adminDo(t, "GET", "/v1/databases/meterdb/usage", nil)
	written, _ := u["rows_written"].(float64)
	read, _ := u["rows_read"].(float64)
	if written < 100 || read < 100 || u["active"] != true {
		t.Fatalf("usage = %v, want rows_written >= 100, rows_read >= 100, active", u)
	}

	e.adminDo(t, "PATCH", "/v1/databases/meterdb", map[string]any{"rows_written_quota": int64(written)})
	_, err := d.Exec("INSERT INTO t VALUES (1000)")
	if err == nil || !strings.Contains(err.Error(), "rows written quota exceeded") {
		t.Fatalf("insert over quota: %v", err)
	}
	if n := count(t, d, "SELECT count(*) FROM t"); n != 100 {
		t.Fatalf("count after blocked insert = %d", n)
	}

	e.adminDo(t, "GET", "/v1/usage", nil)
	b, err := os.ReadFile(sinkFile)
	if err != nil || !strings.Contains(string(b), "meterdb") {
		t.Fatalf("sink file %q: %v", b, err)
	}
}

func (e *env) adminRaw(t *testing.T, method, path, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, "http://"+e.admin+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return resp.StatusCode, out
}

func TestBackupRestore(t *testing.T) {
	bucket := t.TempDir()
	e := startServerWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + bucket
		c.NodeID = "n1"
		c.BackupSyncInterval = 50 * time.Millisecond
	})
	e.createDB(t, "bk", 1<<30)
	d := e.open(t, "bk", e.token(t, "bk", "rw"))
	if _, err := d.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := d.Exec("INSERT INTO t (id, name) VALUES (?, ?)", i, fmt.Sprintf("row%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	code, st := e.adminRaw(t, "GET", "/v1/databases/bk/backup", "")
	if code != 200 || st["enabled"] != true {
		t.Fatalf("backup status: %d %v", code, st)
	}

	code, out := e.adminRaw(t, "POST", "/v1/databases/bk/restore", "")
	if code != 200 {
		t.Fatalf("restore: %d %v", code, out)
	}
	if n := count(t, d, "SELECT COUNT(*) FROM t"); n != 3 {
		t.Fatalf("after restore: %d rows, want 3", n)
	}
	var name string
	if err := d.QueryRow("SELECT name FROM t WHERE id = 3").Scan(&name); err != nil || name != "row3" {
		t.Fatalf("row 3: %q %v", name, err)
	}
	if _, err := d.Exec("INSERT INTO t (id, name) VALUES (4, 'row4')"); err != nil {
		t.Fatal(err)
	}
	if n := count(t, d, "SELECT COUNT(*) FROM t"); n != 4 {
		t.Fatalf("after write: %d rows, want 4", n)
	}

	// Lose the node, recover it on a new data directory, and serve the
	// database again through a cold start.
	tok := e.token(t, "bk", "ro")
	// Created and never opened: its backup is the snapshot create stored.
	e.createDB(t, "fresh", 1<<30)
	freshTok := e.token(t, "fresh", "rw")
	e.stop()
	store, err := backup.OpenStore(context.Background(), "file://"+bucket, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	dataDir := filepath.Join(t.TempDir(), "recovered")
	rep, err := backup.Recover(context.Background(), backup.RecoverOptions{
		Store: store, NodeID: "n1", DataDir: dataDir, DeletedRetention: config.DefaultDeletedRetention,
	})
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(rep.Offloaded) != 2 || rep.Offloaded[0] != "bk" || rep.Offloaded[1] != "fresh" {
		t.Fatalf("recover report: %+v", rep)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "dbs")); !os.IsNotExist(err) {
		t.Fatalf("recover wrote database files: %v", err)
	}
	e2 := startServerWith(t, func(c *config.Config) {
		c.DataDir = dataDir
		c.KeyFile = e.keyFile
		c.BackupURL = "file://" + bucket
		c.NodeID = "n1"
		c.BackupSyncInterval = 50 * time.Millisecond
	})
	d2 := e2.open(t, "bk", tok)
	if n := count(t, d2, "SELECT COUNT(*) FROM t"); n != 4 {
		t.Fatalf("after recover: %d rows, want 4", n)
	}
	fresh := e2.open(t, "fresh", freshTok)
	if _, err := fresh.Exec("CREATE TABLE t (v)"); err != nil {
		t.Fatalf("write to the recovered empty database: %v", err)
	}
	if n := count(t, fresh, "SELECT COUNT(*) FROM t"); n != 0 {
		t.Fatalf("recovered empty database: %d rows, want 0", n)
	}
}
