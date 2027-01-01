package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/admin"
	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

const testSyncInterval = 50 * time.Millisecond

func backupFixture(t *testing.T) *fixture {
	t.Helper()
	url := "file://" + t.TempDir()
	return newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = url
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
	})
}

// sql runs statements through the client API and returns the response code.
func (f *fixture) sql(id string, stmts ...string) (int, *httptest.ResponseRecorder) {
	f.t.Helper()
	var reqs []string
	for _, q := range stmts {
		reqs = append(reqs, fmt.Sprintf(`{"type":"execute","stmt":{"sql":%q}}`, q))
	}
	body := `{"requests":[` + strings.Join(reqs, ",") + `,{"type":"close"}]}`
	req := httptest.NewRequest("POST", "/db/"+id+"/v3/pipeline", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+f.token(id))
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	return rec.Code, rec
}

func (f *fixture) mustSQL(id string, stmts ...string) {
	f.t.Helper()
	code, rec := f.sql(id, stmts...)
	if code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		f.t.Fatalf("sql %v: status %d: %s", stmts, code, rec.Body)
	}
}

func (f *fixture) count(id string) int {
	f.t.Helper()
	code, rec := f.sql(id, "SELECT count(*) FROM t")
	if code != 200 {
		f.t.Fatalf("count: status %d: %s", code, rec.Body)
	}
	n, err := countOf(rec.Body.Bytes())
	if err != nil {
		f.t.Fatalf("count body %s: %v", rec.Body, err)
	}
	return n
}

// countOf decodes the result of a pipeline whose first statement is a
// SELECT count(*).
func countOf(body []byte) (int, error) {
	var out struct {
		Results []struct {
			Response struct {
				Result struct {
					Rows [][]struct{ Value string } `json:"rows"`
				} `json:"result"`
			} `json:"response"`
		} `json:"results"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, err
	}
	if len(out.Results) == 0 || len(out.Results[0].Response.Result.Rows) == 0 || len(out.Results[0].Response.Result.Rows[0]) == 0 {
		return 0, fmt.Errorf("no rows")
	}
	var n int
	if _, err := fmt.Sscan(out.Results[0].Response.Result.Rows[0][0].Value, &n); err != nil {
		return 0, err
	}
	return n, nil
}

func (f *fixture) adminReq(method, path, body string) (int, map[string]any) {
	f.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	rec := httptest.NewRecorder()
	f.s.AdminHandler().ServeHTTP(rec, req)
	var m map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &m)
	return rec.Code, m
}

func (f *fixture) backupStatus(id string) map[string]any {
	f.t.Helper()
	code, m := f.adminReq("GET", "/v1/databases/"+id+"/backup", "")
	if code != 200 {
		f.t.Fatalf("status %d: %v", code, m)
	}
	return m
}

func (f *fixture) txid(id string) float64 {
	v, _ := f.backupStatus(id)["txid"].(float64)
	return v
}

// waitSynced returns once the shipped txid is positive and has stopped
// changing, so every acknowledged write has been shipped.
func (f *fixture) waitSynced(id string) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		last := f.txid(id)
		time.Sleep(6 * testSyncInterval)
		if last > 0 && f.txid(id) == last {
			return
		}
	}
	f.t.Fatalf("database %s did not finish syncing", id)
}

func TestBackupStatusAfterWrite(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("abc")
	m := f.backupStatus("abc")
	if m["enabled"] != true || m["replicating"] != true || m["txid"].(float64) <= 0 {
		t.Fatalf("status %v", m)
	}
	if m["last_sync_at"] == nil || m["last_snapshot_at"] == nil || m["last_error"] != nil {
		t.Fatalf("status %v", m)
	}
	if code, _ := f.adminReq("GET", "/v1/databases/nope/backup", ""); code != 404 {
		t.Fatalf("unknown id: status %d", code)
	}
}

func TestBackupsDisabledStatus(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	if m := f.backupStatus("abc"); len(m) != 1 || m["enabled"] != false {
		t.Fatalf("status %v", m)
	}
	if code, m := f.adminReq("POST", "/v1/databases/abc/restore", ""); code != 409 || m["error"] != "backups are disabled" {
		t.Fatalf("restore: %d %v", code, m)
	}
}

func TestRestoreEndpointPointInTime(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("abc")
	time.Sleep(20 * time.Millisecond)
	at := time.Now().UTC()
	time.Sleep(20 * time.Millisecond)
	f.mustSQL("abc", "INSERT INTO t VALUES (2)", "INSERT INTO t VALUES (3)")
	f.waitSynced("abc")
	if n := f.count("abc"); n != 3 {
		t.Fatalf("before restore: %d rows", n)
	}

	code, m := f.adminReq("POST", "/v1/databases/abc/restore", fmt.Sprintf(`{"timestamp":%q}`, at.Format(time.RFC3339Nano)))
	if code != 200 {
		t.Fatalf("restore: %d %v", code, m)
	}
	restoredTo, err := time.Parse(time.RFC3339Nano, m["restored_to"].(string))
	if err != nil || restoredTo.After(at) || m["txid"].(float64) <= 0 {
		t.Fatalf("restore result %v (%v)", m, err)
	}
	if n := f.count("abc"); n != 1 {
		t.Fatalf("after point-in-time restore: %d rows, want 1", n)
	}

	// A restore to the latest state (empty body, then {}) works too.
	for _, body := range []string{"", "{}"} {
		if code, m := f.adminReq("POST", "/v1/databases/abc/restore", body); code != 200 {
			t.Fatalf("restore %q: %d %v", body, code, m)
		}
	}
}

func TestRestoreRequestErrors(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.createDB("nobackup")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSynced("abc")

	now := time.Now().UTC()
	for _, tc := range []struct {
		name, id, body string
		code           int
		msg            string
	}{
		{"unparsable", "abc", `{"timestamp":"yesterday"}`, 400, "invalid timestamp"},
		{"future", "abc", fmt.Sprintf(`{"timestamp":%q}`, now.Add(time.Hour).Format(time.RFC3339)), 400, "timestamp is in the future"},
		{"too old", "abc", fmt.Sprintf(`{"timestamp":%q}`, now.Add(-200*time.Hour).Format(time.RFC3339)), 400, "timestamp is outside the backup retention window"},
		{"unknown field", "abc", `{"when":"x"}`, 400, "invalid request body"},
		{"before first snapshot", "abc", fmt.Sprintf(`{"timestamp":%q}`, now.Add(-time.Hour).Format(time.RFC3339)), 400, "no backup at or before the requested time"},
		{"unknown id", "nope", ``, 404, "database not found"},
		{"no backup", "nobackup", ``, 409, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, m := f.adminReq("POST", "/v1/databases/"+tc.id+"/restore", tc.body)
			if code != tc.code || (tc.msg != "" && m["error"] != tc.msg) {
				t.Fatalf("got %d %v, want %d %q", code, m, tc.code, tc.msg)
			}
		})
	}
}

func TestRestoreWhileClientsConnected(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (0)")
	f.waitSynced("abc")

	var acked, unavailable atomic.Int64
	var bad atomic.Value
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				code, rec := f.sql("abc", "INSERT INTO t VALUES (1)")
				switch {
				case code == 200 && !strings.Contains(rec.Body.String(), `"error"`):
					acked.Add(1)
				case code == 503 && rec.Header().Get("Retry-After") == "1":
					unavailable.Add(1)
					time.Sleep(5 * time.Millisecond)
				default:
					bad.Store(fmt.Sprintf("status %d retry-after %q: %s", code, rec.Header().Get("Retry-After"), rec.Body))
					return
				}
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	for range 3 {
		if code, m := f.adminReq("POST", "/v1/databases/abc/restore", ""); code != 200 {
			t.Errorf("restore: %d %v", code, m)
		}
		time.Sleep(100 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if v := bad.Load(); v != nil {
		t.Fatalf("unexpected client response: %v", v)
	}
	if got, want := f.count("abc"), int(acked.Load())+1; got != want {
		t.Fatalf("count = %d, want %d (acknowledged inserts + 1)", got, want)
	}
	if unavailable.Load() == 0 {
		t.Fatal("no request got 503 with Retry-After: 1 during the restores")
	}
	t.Logf("acknowledged %d inserts, %d requests got 503", acked.Load(), unavailable.Load())
}

func TestBackupsDisabledTurso(t *testing.T) {
	lib := enginetest.LibPath(t, "turso")
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	f := newFixtureWith(t, func(c *config.Config) {
		c.Engine = "turso"
		c.EngineLib = lib
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
	})
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "backups are disabled with --engine turso") {
		t.Fatalf("warning not logged: %s", buf.String())
	}
	f.createDB("abc")
	if m := f.backupStatus("abc"); m["enabled"] != false {
		t.Fatalf("status %v", m)
	}
}

func TestShutdownFinalSync(t *testing.T) {
	dir := t.TempDir()
	bucket := "file://" + t.TempDir()
	mod := func(c *config.Config) {
		c.DataDir = dir
		c.KeyFile = filepath.Join(dir, "token-key.pem")
		c.BackupURL = bucket
		c.NodeID = "n1"
		c.BackupSyncInterval = time.Hour // only the final sync can ship the last write
	}
	f := newFixtureWith(t, mod)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")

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
	req, err := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline",
		strings.NewReader(`{"requests":[{"type":"execute","stmt":{"sql":"INSERT INTO t VALUES (1)"}},{"type":"close"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token("abc"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("insert: %v %v", err, resp)
	}
	resp.Body.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	// A new server on the same data and bucket restores from the backup only.
	for _, name := range []string{"data.db", "data.db-wal", "data.db-shm"} {
		os.Remove(filepath.Join(dir, "dbs", "abc", name))
	}
	g := newFixtureWith(t, mod)
	if code, m := g.adminReq("POST", "/v1/databases/abc/restore", ""); code != 200 {
		t.Fatalf("restore: %d %v", code, m)
	}
	if n := g.count("abc"); n != 1 {
		t.Fatalf("after restore: %d rows, want 1", n)
	}
}

// waitSyncedOnce waits for the first shipped transaction.
func (f *fixture) waitSyncedOnce(id string) {
	f.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if f.txid(id) > 0 {
			return
		}
	}
	f.t.Fatal("no backup shipped")
}

// A stream opened after the id is blocked, by a request that acquired its
// handle earlier, must not make the restore wait for the stream timeout.
func TestRestoreClosesStreamOpenedAfterBlock(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("abc")

	ctx := context.Background()
	h, err := f.s.manager.Acquire(ctx, "abc", engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := h.Connect()
	if err != nil {
		t.Fatal(err)
	}
	stream, err := hrana.NewStream(conn, hrana.StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		code int
		m    map[string]any
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		code, m := f.adminReq("POST", "/v1/databases/abc/restore", "")
		done <- result{code, m}
	}()
	for {
		hh, err := f.s.manager.Acquire(ctx, "abc", engine.OpenOptions{})
		if err != nil {
			break // blocked by Exclusive
		}
		hh.Release()
		time.Sleep(time.Millisecond)
	}
	lease, err := f.s.registry.Begin("abc", "t:t1", stream, h.Release)
	if err != nil {
		t.Fatal(err)
	}
	lease.Return()

	select {
	case r := <-done:
		if r.code != 200 {
			t.Fatalf("restore: %d %v", r.code, r.m)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore waited for the stream")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("restore took %s", d)
	}
}

// cancelOnGet cancels a context when the first object is read.
type cancelOnGet struct {
	backup.Store
	cancel context.CancelFunc
}

func (s cancelOnGet) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s.cancel()
	return s.Store.Get(context.WithoutCancel(ctx), key)
}

func (s cancelOnGet) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	s.cancel()
	return s.Store.GetRange(context.WithoutCancel(ctx), key, off, n)
}

// The restore finishes, including the backup state reset, when the admin
// client disconnects while it runs.
func TestRestoreSurvivesAdminDisconnect(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("abc")
	before := f.backupStatus("abc")["chain"].(float64)

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := backup.NewService(backup.Options{
		Store:   cancelOnGet{f.s.backupStore, cancel},
		Meta:    f.s.store,
		Engine:  enginetest.Engine(t),
		DataDir: f.dataDir,
	})
	h := admin.NewHandler(admin.Deps{
		Store: f.s.store, Manager: f.s.manager, Registry: f.s.registry, Meter: f.s.meter,
		Backups: svc, BackupRetention: time.Hour,
	}, strings.Repeat("a", 32))
	req := httptest.NewRequest("POST", "/v1/databases/abc/restore", nil).WithContext(reqCtx)
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("restore: %d %s", rec.Code, rec.Body)
	}
	if after := f.backupStatus("abc")["chain"].(float64); after <= before {
		t.Fatalf("chain %v -> %v: backup state was not reset", before, after)
	}
}

// TestShutdownHonoursOneDeadline checks that a hung usage flush cannot extend
// shutdown past ShutdownTimeout, and that the final syncs finish before it.
func TestShutdownHonoursOneDeadline(t *testing.T) {
	const timeout = 2 * time.Second
	release := make(chan struct{})
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(hung.Close)
	t.Cleanup(func() { close(release) })
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = time.Hour // only the final sync can record a clean stop
		c.ShutdownTimeout = timeout
		c.UsageSink = "webhook:" + hung.URL
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")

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
	req, err := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline",
		strings.NewReader(`{"requests":[{"type":"execute","stmt":{"sql":"INSERT INTO t VALUES (1)"}},{"type":"close"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token("abc"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("insert: %v %v", err, resp)
	}
	resp.Body.Close()

	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(timeout + time.Second):
		t.Fatalf("Serve still running %v after cancel", timeout+time.Second)
	}
	if elapsed := time.Since(start); elapsed > timeout+time.Second {
		t.Fatalf("shutdown took %v, want within %v", elapsed, timeout+time.Second)
	}
	// Serve closed the server's store; read the state through a new handle.
	ms, err := meta.Open(filepath.Join(f.dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	st, err := ms.GetBackupState(context.Background(), "abc")
	if err != nil {
		t.Fatal(err)
	}
	if st.CleanChecksum == nil {
		t.Fatal("no clean stop recorded: final sync did not complete")
	}
}

// hangingPutStore blocks Put of keys starting with prefix until its context
// ends once hang is set.
type hangingPutStore struct {
	backup.Store
	hang   *atomic.Bool
	prefix string
}

func (s hangingPutStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s hangingPutStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s hangingPutStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s hangingPutStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if s.hang.Load() && strings.HasPrefix(key, s.prefix) {
		<-ctx.Done()
		return ctx.Err()
	}
	return put(ctx, key, r)
}

// While uploads are paused, an open database with unshipped frames older than
// MaxUnsynced makes /readyz report degraded, still with status 200.
func TestReadyzDegradedWhileBackupsLag(t *testing.T) {
	var hang atomic.Bool
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return pausedPutStore{s, &hang} }
	t.Cleanup(func() { wrapBackupStore = old })
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
		c.MaxUnsynced = 300 * time.Millisecond
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")
	cancel, done, _ := f.startServe()
	defer func() {
		cancel()
		<-done
	}()
	waitReady(t, f.s, true, 5*time.Second)
	checkJSON(t, f.get("GET", "/readyz"), 200, `{"status":"ok"}`)

	hang.Store(true)
	f.mustSQL("abc", "INSERT INTO t VALUES (1)")
	waitReadyz(t, f, `{"status":"degraded"}`)
	hang.Store(false)
	waitReadyz(t, f, `{"status":"ok"}`)
}

func waitReadyz(t *testing.T, f *fixture, body string) {
	t.Helper()
	var last string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		rec := f.get("GET", "/readyz")
		if last = rec.Body.String(); rec.Code == 200 && strings.TrimSpace(last) == body {
			return
		}
	}
	t.Fatalf("/readyz body %q, want %s", last, body)
}

// A hung database upload uses up the shutdown deadline in the final syncs. The
// usage counts still reach the local meta store.
func TestShutdownCommitsUsageWithHungStore(t *testing.T) {
	const timeout = 2 * time.Second
	var hang atomic.Bool
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return hangingPutStore{s, &hang, "dbs/"} }
	t.Cleanup(func() { wrapBackupStore = old })
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = time.Hour
		c.ShutdownTimeout = timeout
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")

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
	req, err := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline",
		strings.NewReader(`{"requests":[{"type":"execute","stmt":{"sql":"INSERT INTO t VALUES (1)"}},{"type":"close"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token("abc"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("insert: %v %v", err, resp)
	}
	resp.Body.Close()

	hang.Store(true)
	start := time.Now()
	cancel()
	limit := timeout + 3*time.Second
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("Serve still running %v after cancel", limit)
	}
	if elapsed := time.Since(start); elapsed > limit {
		t.Fatalf("shutdown took %v, want within %v", elapsed, limit)
	}
	ms, err := meta.Open(filepath.Join(f.dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	u, err := ms.GetUsage(context.Background(), "abc", time.Now().UTC().Format("2006-01"))
	if err != nil {
		t.Fatal(err)
	}
	if u.RowsWritten == 0 {
		t.Fatalf("usage lost at shutdown: %+v", u)
	}
}

// The final syncs use up the whole shutdown deadline; the final meta backup
// still uploads, under its own time limit.
func TestFinalMetaBackupAfterDeadline(t *testing.T) {
	var hang atomic.Bool
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return hangingPutStore{s, &hang, "dbs/"} }
	t.Cleanup(func() { wrapBackupStore = old })
	backupDir := t.TempDir()
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + backupDir
		c.NodeID = "n1"
		c.BackupSyncInterval = time.Hour
		c.ShutdownTimeout = 2 * time.Second
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")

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

	hang.Store(true)
	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Serve still running after cancel")
	}
	fi, err := os.Stat(filepath.Join(backupDir, filepath.FromSlash(backup.MetaKey("n1"))))
	if err != nil {
		t.Fatalf("meta backup missing: %v", err)
	}
	if fi.ModTime().Before(start) {
		t.Fatalf("meta backup written %v, before shutdown began %v", fi.ModTime(), start)
	}
}

// A backup-state save stuck in the meta writer delays the queue flush before
// the final meta backup, but must not use up the final upload's time limit.
func TestFinalMetaBackupAfterStuckStateFlush(t *testing.T) {
	oldFlush, oldFinal := flushStatesTimeout, finalMetaBackupTimeout
	flushStatesTimeout, finalMetaBackupTimeout = 300*time.Millisecond, time.Second
	t.Cleanup(func() { flushStatesTimeout, finalMetaBackupTimeout = oldFlush, oldFinal })
	entered := make(chan struct{}, 1)
	t.Cleanup(meta.SetPutStateHookForTesting(func(b meta.BackupState) error {
		if b.DatabaseID == "stuck" {
			entered <- struct{}{}
			time.Sleep(2 * time.Second)
		}
		return nil
	}))
	backupDir := t.TempDir()
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + backupDir
		c.NodeID = "n1"
		c.BackupSyncInterval = time.Hour
		c.ShutdownTimeout = 2 * time.Second
	})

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

	go f.s.store.PutBackupState(context.Background(), meta.BackupState{DatabaseID: "stuck", UpdatedAt: time.Now()})
	<-entered
	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Serve still running after cancel")
	}
	fi, err := os.Stat(filepath.Join(backupDir, filepath.FromSlash(backup.MetaKey("n1"))))
	if err != nil {
		t.Fatalf("meta backup missing: %v", err)
	}
	if fi.ModTime().Before(start) {
		t.Fatalf("meta backup written %v, before shutdown began %v", fi.ModTime(), start)
	}
}

// pausedPutStore holds Put of database keys while paused is set, then
// completes it.
type pausedPutStore struct {
	backup.Store
	paused *atomic.Bool
}

func (s pausedPutStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s pausedPutStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s pausedPutStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s pausedPutStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	for strings.HasPrefix(key, "dbs/") && s.paused.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return put(ctx, key, r)
}

// While a database's uploads hang, its writes are refused once they have
// waited --max-unsynced for a sync; reads still work, and writes resume once
// uploads do.
func TestWritesRefusedWhileBackupLags(t *testing.T) {
	var hang atomic.Bool
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return pausedPutStore{s, &hang} }
	t.Cleanup(func() { wrapBackupStore = old })
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
		c.MaxUnsynced = 2 * time.Second
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")

	hang.Store(true)
	start := time.Now()
	f.mustSQL("abc", "INSERT INTO t VALUES (1)")
	var body string
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		code, rec := f.sql("abc", "INSERT INTO t VALUES (2)")
		body = rec.Body.String()
		if code != 200 {
			t.Fatalf("status %d: %s", code, body)
		}
		if strings.Contains(body, `"code":"BACKUP_UNAVAILABLE"`) {
			break
		}
		if strings.Contains(body, `"error"`) {
			t.Fatalf("unexpected error: %s", body)
		}
		if time.Now().After(deadline) {
			t.Fatalf("writes never refused: %s", body)
		}
	}
	// The lag counts from the start of the last clean sync, which may begin
	// up to a sync interval before the hang.
	if waited := time.Since(start); waited < 2*time.Second-2*testSyncInterval {
		t.Fatalf("writes refused after %s, before --max-unsynced", waited)
	}
	n := f.count("abc")
	code, rec := f.sql("abc", "INSERT INTO t VALUES (3)")
	if code != 200 || !strings.Contains(rec.Body.String(), `"code":"BACKUP_UNAVAILABLE"`) {
		t.Fatalf("status %d: %s", code, rec.Body)
	}
	if got := f.count("abc"); got != n {
		t.Fatalf("refused write ran: %d rows, want %d", got, n)
	}

	hang.Store(false)
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		code, rec := f.sql("abc", "INSERT INTO t VALUES (4)")
		if code == 200 && !strings.Contains(rec.Body.String(), `"error"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("writes did not resume: %d %s", code, rec.Body)
		}
	}
}

// panicPutStore panics in Put of database keys while panicking is set.
type panicPutStore struct {
	backup.Store
	panicking *atomic.Bool
}

func (s panicPutStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s panicPutStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s panicPutStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s panicPutStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if strings.HasPrefix(key, "dbs/") && s.panicking.Load() {
		panic("injected put panic")
	}
	return put(ctx, key, r)
}

// After a database's replicator panics, new streams' writes are refused
// once --max-unsynced has passed since its last clean sync.
func TestWritesRefusedAfterReplicatorPanic(t *testing.T) {
	var panicking atomic.Bool
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return panicPutStore{s, &panicking} }
	t.Cleanup(func() { wrapBackupStore = old })
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
		c.MaxUnsynced = 500 * time.Millisecond
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")
	panicking.Store(true)
	f.mustSQL("abc", "INSERT INTO t VALUES (1)")
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		st, err := f.s.backups.Status(context.Background(), "abc")
		if err == nil && !st.Replicating {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replicator did not stop")
		}
	}
	time.Sleep(600 * time.Millisecond)
	code, rec := f.sql("abc", "INSERT INTO t VALUES (2)")
	if code != 200 || !strings.Contains(rec.Body.String(), `"code":"BACKUP_UNAVAILABLE"`) {
		t.Fatalf("status %d: %s", code, rec.Body)
	}
	if got := f.count("abc"); got != 1 {
		t.Fatalf("rows = %d, want 1", got)
	}
}

// slowSnapshotStore holds Put of snapshot (level 9) files while paused is
// set, and reports each held Put on entered.
type slowSnapshotStore struct {
	backup.Store
	paused  *atomic.Bool
	entered chan struct{}
}

func (s slowSnapshotStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s slowSnapshotStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s slowSnapshotStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s slowSnapshotStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if strings.Contains(key, fmt.Sprintf("/ltx/%d/", backup.SnapshotLevel)) && s.paused.Load() {
		select {
		case s.entered <- struct{}{}:
		default:
		}
		for s.paused.Load() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	return put(ctx, key, r)
}

// Writes are not refused while a periodic snapshot takes longer than
// --max-unsynced to upload: commits keep shipping meanwhile.
func TestWritesAcceptedWhileSnapshotUploads(t *testing.T) {
	var paused atomic.Bool
	entered := make(chan struct{}, 1)
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return slowSnapshotStore{s, &paused, entered} }
	t.Cleanup(func() { wrapBackupStore = old })
	f := newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
		c.BackupSnapshotInterval = time.Millisecond
		c.MaxUnsynced = 500 * time.Millisecond
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")
	paused.Store(true)
	f.mustSQL("abc", "INSERT INTO t VALUES (0)")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no snapshot upload started")
	}
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		f.mustSQL("abc", "INSERT INTO t VALUES (1)")
	}
	paused.Store(false)
}
