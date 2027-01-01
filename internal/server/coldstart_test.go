package server

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// gatedGetStore counts the Gets of LTX files and, while gate is set, holds
// them until the gate closes or their context ends; while fail is set it
// fails them.
type gatedGetStore struct {
	backup.Store
	gets *atomic.Int32
	gate *atomic.Pointer[chan struct{}]
	fail *atomic.Bool
}

func (s gatedGetStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.Contains(key, "/ltx/") {
		s.gets.Add(1)
		if s.fail.Load() {
			return nil, errors.New("injected get failure")
		}
		if g := s.gate.Load(); g != nil {
			select {
			case <-*g:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return s.Store.Get(ctx, key)
}

type coldFixture struct {
	*fixture
	gets *atomic.Int32
	gate *atomic.Pointer[chan struct{}]
	fail *atomic.Bool
}

func newColdFixture(t *testing.T, mod func(*config.Config)) *coldFixture {
	t.Helper()
	cf := &coldFixture{gets: &atomic.Int32{}, gate: &atomic.Pointer[chan struct{}]{}, fail: &atomic.Bool{}}
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return gatedGetStore{s, cf.gets, cf.gate, cf.fail} }
	t.Cleanup(func() { wrapBackupStore = old })
	url := "file://" + t.TempDir()
	cf.fixture = newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = url
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
		if mod != nil {
			mod(c)
		}
	})
	return cf
}

// closeGate holds LTX Gets until the returned func is called.
func (f *coldFixture) closeGate() (open func()) {
	ch := make(chan struct{})
	f.gate.Store(&ch)
	var once sync.Once
	open = func() {
		once.Do(func() {
			f.gate.Store(nil)
			close(ch)
		})
	}
	f.t.Cleanup(open)
	return open
}

// offloadedDB creates id with n rows, offloads it and resets the Get count.
func (f *coldFixture) offloadedDB(id string, n int) {
	f.t.Helper()
	f.createDB(id)
	f.mustSQL(id, "CREATE TABLE t (v)")
	for i := 0; i < n; i++ {
		f.mustSQL(id, "INSERT INTO t VALUES (1)")
	}
	f.waitSynced(id)
	if code, m := f.adminReq("POST", "/v1/databases/"+id+"/offload", ""); code != 204 {
		f.t.Fatalf("offload: %d %v", code, m)
	}
	if f.hasDir(id) {
		f.t.Fatal("offload left the directory")
	}
	f.gets.Store(0)
}

func (f *fixture) hasDir(id string) bool {
	_, err := os.Stat(dbmanager.DBDir(f.dataDir, id))
	return err == nil
}

func (f *fixture) state(id string) meta.Database {
	f.t.Helper()
	d, err := f.s.store.GetDatabaseIncludingDeleted(context.Background(), id)
	if err != nil {
		f.t.Fatal(err)
	}
	return d
}

func TestColdStartOnFirstRequest(t *testing.T) {
	f := newColdFixture(t, nil)
	f.offloadedDB("abc", 3)
	if n := f.count("abc"); n != 3 {
		t.Fatalf("rows after cold start = %d", n)
	}
	if d := f.state("abc"); d.State != meta.StateActive || d.Offload != nil || !f.hasDir("abc") {
		t.Fatalf("after cold start: %+v", d)
	}
	f.mustSQL("abc", "INSERT INTO t VALUES (2)")
	if n := f.count("abc"); n != 4 {
		t.Fatalf("rows after a write = %d", n)
	}
	// A database never opened before its offload restores as well.
	f.createDB("fresh")
	if code, m := f.adminReq("POST", "/v1/databases/fresh/offload", ""); code != 204 {
		t.Fatalf("offload: %d %v", code, m)
	}
	if code, rec := f.sql("fresh", "SELECT 1"); code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("fresh after offload: %d %s", code, rec.Body)
	}
}

// TestColdStartTimeoutThenRetry: a request that waits past
// --cold-start-timeout gets 503 with Retry-After, and so does one arriving
// meanwhile; neither starts a second restore, and once the restore ends a
// retry gets the data, never an empty database.
func TestColdStartTimeoutThenRetry(t *testing.T) {
	f := newColdFixture(t, func(c *config.Config) { c.ColdStartTimeout = 100 * time.Millisecond })
	f.offloadedDB("abc", 3)
	open := f.closeGate()
	for i := 0; i < 2; i++ {
		code, rec := f.sql("abc", "SELECT count(*) FROM t")
		if code != 503 || rec.Header().Get("Retry-After") != "1" || !strings.Contains(rec.Body.String(), "database is being restored from backup") {
			t.Fatalf("request %d during cold start: %d %v %s", i, code, rec.Header(), rec.Body)
		}
	}
	if d := f.state("abc"); d.State != meta.StateOffloaded {
		t.Fatalf("state during cold start: %s", d.State)
	}
	open()
	deadline := time.Now().Add(10 * time.Second)
	for {
		code, _ := f.sql("abc", "SELECT count(*) FROM t")
		if code == 200 {
			break
		}
		if code != 503 || time.Now().After(deadline) {
			t.Fatalf("retry: %d", code)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := f.count("abc"); n != 3 {
		t.Fatalf("rows = %d", n)
	}
	if n := f.gets.Load(); n != 1 {
		t.Fatalf("LTX gets = %d, want one restore's", n)
	}
}

func TestColdStartConcurrentRequestsShareRestore(t *testing.T) {
	f := newColdFixture(t, nil)
	f.offloadedDB("abc", 2)
	open := f.closeGate()
	var wg sync.WaitGroup
	type result struct {
		code int
		body string
	}
	results := make(chan result, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, rec := f.sql("abc", "SELECT count(*) FROM t")
			results <- result{code, rec.Body.String()}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	open()
	wg.Wait()
	close(results)
	// Each joined request saw the restored rows, not an empty database.
	for r := range results {
		n, err := countOf([]byte(r.body))
		if r.code != 200 || err != nil || n != 2 {
			t.Fatalf("status %d, count %d, %v: %s", r.code, n, err, r.body)
		}
	}
	if n := f.gets.Load(); n != 1 {
		t.Fatalf("LTX gets = %d, want one restore's", n)
	}
}

func TestColdStartFailureThenRecovery(t *testing.T) {
	f := newColdFixture(t, nil)
	f.offloadedDB("abc", 2)
	f.fail.Store(true)
	code, rec := f.sql("abc", "SELECT count(*) FROM t")
	if code != 503 || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("failed cold start: %d %v %s", code, rec.Header(), rec.Body)
	}
	if d := f.state("abc"); d.State != meta.StateOffloaded || d.Offload == nil || f.hasDir("abc") {
		t.Fatalf("after failure: %+v, dir %v", d, f.hasDir("abc"))
	}
	f.fail.Store(false)
	if n := f.count("abc"); n != 2 {
		t.Fatalf("rows after recovery = %d", n)
	}
}

// TestAdminDeleteDuringColdStart: a delete while the restore runs is refused
// with 503 and Retry-After, and succeeds once the restore is done.
func TestAdminDeleteDuringColdStart(t *testing.T) {
	f := newColdFixture(t, func(c *config.Config) { c.ColdStartTimeout = 50 * time.Millisecond })
	f.offloadedDB("abc", 1)
	open := f.closeGate()
	if code, _ := f.sql("abc", "SELECT 1"); code != 503 {
		t.Fatalf("cold start: %d", code)
	}
	rec := f.adminDelete("/v1/databases/abc")
	if rec.Code != 503 || rec.Header().Get("Retry-After") == "" || !strings.Contains(rec.Body.String(), "database is being restored from backup") {
		t.Fatalf("delete during cold start: %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
	if d := f.state("abc"); d.DeletedAt != nil {
		t.Fatal("deleted during cold start")
	}
	// Other operations that touch the files are refused too.
	if code, m := f.adminReq("POST", "/v1/databases/abc/restore", ""); code != 409 || m["error"] != "database is busy" {
		t.Fatalf("admin restore during cold start: %d %v", code, m)
	}
	if code, m := f.adminReq("POST", "/v1/databases/abc/offload", ""); code != 409 {
		t.Fatalf("offload during cold start: %d %v", code, m)
	}
	open()
	if n := f.count("abc"); n != 1 {
		t.Fatalf("rows = %d", n)
	}
	if rec := f.adminDelete("/v1/databases/abc"); rec.Code != 204 {
		t.Fatalf("delete after cold start: %d %s", rec.Code, rec.Body)
	}
}

// TestAdminRestoreOfOffloadedDatabase: an admin restore of an offloaded
// database runs as a full restore and makes it active.
func TestAdminRestoreOfOffloadedDatabase(t *testing.T) {
	f := newColdFixture(t, nil)
	f.offloadedDB("abc", 2)
	chain := f.backupStatus("abc")["chain"]
	code, m := f.adminReq("POST", "/v1/databases/abc/restore", "")
	if code != 200 {
		t.Fatalf("restore: %d %v", code, m)
	}
	if d := f.state("abc"); d.State != meta.StateActive || d.Offload != nil || !f.hasDir("abc") {
		t.Fatalf("after restore: %+v", d)
	}
	if got := f.backupStatus("abc")["chain"]; got == chain {
		t.Fatalf("chain %v unchanged by restore", got)
	}
	if n := f.count("abc"); n != 2 {
		t.Fatalf("rows = %d", n)
	}
}

// TestShutdownDuringColdStart: closing the server while a restore runs ends
// it; the row stays offloaded and no files are left.
func TestShutdownDuringColdStart(t *testing.T) {
	dir := t.TempDir()
	f := newColdFixture(t, func(c *config.Config) {
		c.DataDir = dir
		c.KeyFile = filepath.Join(dir, "token-key.pem")
		c.ColdStartTimeout = 50 * time.Millisecond
	})
	f.offloadedDB("abc", 1)
	f.closeGate()
	if code, _ := f.sql("abc", "SELECT 1"); code != 503 {
		t.Fatalf("cold start: %d", code)
	}
	done := make(chan error, 1)
	go func() { done <- f.s.closeResources() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not finish")
	}
	ms, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	d, err := ms.GetDatabase(context.Background(), "abc")
	if err != nil || d.State != meta.StateOffloaded || d.Offload == nil {
		t.Fatalf("after shutdown: %+v, %v", d, err)
	}
	if f.hasDir("abc") {
		t.Fatal("files left by an interrupted cold start")
	}
}

// TestReleasedDatabaseNotOpened: a released database is never opened here.
func TestReleasedDatabaseNotOpened(t *testing.T) {
	f := backupFixture(t)
	f.createDB("abc")
	if err := f.s.store.SetState(context.Background(), "abc", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	code, rec := f.sql("abc", "SELECT 1")
	if code != 421 || !strings.Contains(rec.Body.String(), "database_not_on_node") {
		t.Fatalf("released: %d %s", code, rec.Body)
	}
	if f.hasDir("abc") {
		t.Fatal("request created the directory of a released database")
	}
}
