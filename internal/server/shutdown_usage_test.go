package server

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// holdMetaWriter holds BEGIN IMMEDIATE on meta.db from a separate connection,
// which blocks the meta store's writer until release is called.
func holdMetaWriter(t *testing.T, dataDir string) (release func()) {
	t.Helper()
	dsn := (&url.URL{Scheme: "file", Opaque: (&url.URL{Path: filepath.Join(dataDir, "meta.db")}).EscapedPath(),
		RawQuery: url.Values{"_pragma": {"busy_timeout(5000)"}}.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			conn.ExecContext(context.Background(), "ROLLBACK")
			conn.Close()
			db.Close()
		})
	}
	t.Cleanup(release)
	return release
}

// onFirstPutStore calls fn on the first Put after armed is set, then lets the
// Put through.
type onFirstPutStore struct {
	backup.Store
	once  sync.Once
	armed *atomic.Bool
	fn    func()
}

func (s *onFirstPutStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s *onFirstPutStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s *onFirstPutStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s *onFirstPutStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if s.armed.Load() {
		s.once.Do(s.fn)
	}
	return put(ctx, key, r)
}

// The usage commit must happen before the final syncs start: those can hold
// the meta writer long enough for a later commit to time out.
func TestShutdownFlushesUsageBeforeFinalSyncs(t *testing.T) {
	var armed atomic.Bool
	var f *fixture
	var atFirstPut meta.Usage
	var getErr error
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store {
		return &onFirstPutStore{Store: s, armed: &armed, fn: func() {
			atFirstPut, getErr = f.s.store.GetUsage(context.Background(), "abc", time.Now().UTC().Format("2006-01"))
		}}
	}
	t.Cleanup(func() { wrapBackupStore = old })
	f = newFixtureWith(t, func(c *config.Config) {
		c.BackupURL = "file://" + t.TempDir()
		c.NodeID = "n1"
		c.BackupSyncInterval = time.Hour
		c.ShutdownTimeout = 10 * time.Second
	})
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)")
	f.waitSyncedOnce("abc")
	f.mustSQL("abc", "INSERT INTO t VALUES (1)")

	armed.Store(true)
	if err := f.s.closeResources(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if getErr != nil {
		t.Fatalf("usage read at first final-sync upload: %v", getErr)
	}
	if atFirstPut.RowsWritten == 0 {
		t.Fatalf("usage not committed when the final syncs started: %+v", atFirstPut)
	}
}

func TestShutdownUsageFlushFailureIsWarning(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	oldLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&lockedWriter{&mu, &buf}, nil)))
	t.Cleanup(func() { slog.SetDefault(oldLog) })

	f := newFixture(t)
	f.s.meter.Record("abc", 1, 1)
	release := holdMetaWriter(t, f.dataDir)
	err := f.s.closeResources()
	release()
	if err != nil {
		t.Fatalf("close returned %v, want nil", err)
	}
	mu.Lock()
	logs := buf.String()
	mu.Unlock()
	found := false
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "usage") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no WARN line about usage flush in logs:\n%s", logs)
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
