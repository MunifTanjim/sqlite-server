package capi_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

// systemSQLite returns the path of an unpatched SQLite library installed on
// the machine, or "" when none is found.
func systemSQLite() string {
	var candidates []string
	switch runtime.GOOS {
	case "linux":
		candidates = []string{
			"/usr/lib/x86_64-linux-gnu/libsqlite3.so.0",
			"/usr/lib/aarch64-linux-gnu/libsqlite3.so.0",
			"/usr/lib64/libsqlite3.so.0",
			"/usr/lib/libsqlite3.so.0",
			"/home/linuxbrew/.linuxbrew/lib/libsqlite3.so",
		}
	case "darwin":
		candidates = []string{"/usr/lib/libsqlite3.dylib", "/opt/homebrew/opt/sqlite/lib/libsqlite3.dylib"}
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

func TestLoadRejectsWrongLibrary(t *testing.T) {
	t.Run("TursoAsSQLite", func(t *testing.T) {
		path := enginetest.FindLib("turso")
		if path == "" {
			t.Skip("turso library missing")
		}
		_, err := capi.Load(path, capi.ProfileSQLite)
		if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "Turso library") {
			t.Errorf("err = %v, want message containing %q and \"Turso library\"", err, path)
		}
	})
	t.Run("UnpatchedSQLite", func(t *testing.T) {
		path := systemSQLite()
		if path == "" {
			t.Skip("no system libsqlite3 found")
		}
		_, err := capi.Load(path, capi.ProfileSQLite)
		if err == nil || !strings.Contains(err.Error(), path) || (!strings.Contains(err.Error(), "row counters") && !strings.Contains(err.Error(), "SQLite version")) {
			t.Errorf("err = %v, want message containing %q and \"row counters\" or \"SQLite version\"", err, path)
		}
	})
	t.Run("SQLiteAsTurso", func(t *testing.T) {
		path := enginetest.FindLib("sqlite")
		if path == "" {
			t.Skip("sqlite library missing")
		}
		_, err := capi.Load(path, capi.ProfileTurso)
		if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "not a Turso library") {
			t.Errorf("err = %v, want message containing %q and \"not a Turso library\"", err, path)
		}
	})
	t.Run("UnknownProfile", func(t *testing.T) {
		path := enginetest.FindLib("sqlite")
		if path == "" {
			t.Skip("sqlite library missing")
		}
		if _, err := capi.Load(path, capi.Profile("bogus")); err == nil || !strings.Contains(err.Error(), "bogus") {
			t.Errorf("err = %v, want message naming the profile", err)
		}
	})
}

func TestRowCountsFollowD1Rules(t *testing.T) {
	db, err := enginetest.Engine(t).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	mustExec(t, c, "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "CREATE INDEX t_v ON t(v)")
	var written uint64
	for i := range 1000 {
		res, err := c.Execute(context.Background(), engine.Stmt{
			SQL:  "INSERT INTO t(v) VALUES (?)",
			Args: []engine.Value{{Kind: engine.KindInt, Int: int64(i + 1)}},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		written += res.RowsWritten
	}
	if written != 2000 {
		t.Errorf("1000 inserts: RowsWritten = %d, want 2000", written)
	}
	for _, tc := range []struct {
		sql           string
		read, written uint64
	}{
		{"UPDATE t SET v=v+1 WHERE id<=10", 11, 20},
		{"SELECT v FROM t WHERE id=500", 1, 0},
		{"SELECT v FROM t WHERE v=500", 2, 0},
		{"SELECT count(*) FROM t", 1000, 0},
	} {
		res := mustExec(t, c, tc.sql)
		if res.RowsRead != tc.read || res.RowsWritten != tc.written {
			t.Errorf("%s: read=%d written=%d, want read=%d written=%d", tc.sql, res.RowsRead, res.RowsWritten, tc.read, tc.written)
		}
	}
}

// TestTursoIgnoresSQLiteOnlyOptions checks that options backed by functions
// the turso library stubs out are not called there: a stub call aborts the
// process.
func TestTursoIgnoresSQLiteOnlyOptions(t *testing.T) {
	lib, err := capi.Load(enginetest.LibPath(t, "turso"), capi.ProfileTurso)
	if err != nil {
		t.Fatal(err)
	}
	lib.SetHardHeapLimit(1 << 30)
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{
		MaxValueBytes: 32 << 20,
		MaxSQLBytes:   10 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	mustExec(t, c, "SELECT 1")
	mustExec(t, c, "CREATE TABLE t(x)")
	res, err := c.Execute(context.Background(), engine.Stmt{
		SQL:    "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r LIMIT 1000) INSERT INTO t SELECT x FROM r",
		Limits: engine.RowLimits{Read: 1, Written: 1},
	}, nil)
	if err != nil || res.AffectedRowCount != 1000 {
		t.Fatalf("insert with Limits: %+v, %v; want 1000 rows inserted (Limits are ignored)", res, err)
	}
	a, ok := c.(engine.AccessSetter)
	if !ok {
		t.Fatal("conn does not implement engine.AccessSetter")
	}
	a.SetAccess(engine.AccessReadOnly)
	mustExec(t, c, "SELECT count(*) FROM t")
}
