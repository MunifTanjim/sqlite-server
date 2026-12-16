package capi_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

var profiles = []string{"sqlite", "turso"}

// eachProfile runs f as one subtest per profile, with that profile's library
// loaded. LibPath skips a profile whose library is missing.
func eachProfile(t *testing.T, f func(t *testing.T, lib *capi.Lib)) {
	for _, p := range profiles {
		t.Run(p, func(t *testing.T) {
			lib, err := capi.Load(enginetest.LibPath(t, p), capi.Profile(p))
			if err != nil {
				t.Fatal(err)
			}
			f(t, lib)
		})
	}
}

func TestConformance(t *testing.T) {
	eachProfile(t, func(t *testing.T, lib *capi.Lib) {
		enginetest.Run(t, capi.New(lib))
	})
}

func TestLoadErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.so")
	if _, err := capi.Load(missing, capi.ProfileSQLite); err == nil || !strings.Contains(err.Error(), missing) {
		t.Errorf("missing path: err = %v, want message containing %q", err, missing)
	}
	bad := filepath.Join(t.TempDir(), "bad.so")
	if err := os.WriteFile(bad, []byte("not a library"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := capi.Load(bad, capi.ProfileSQLite); err == nil {
		t.Error("non-library file: want error")
	}
}

func TestAffectedRowsNotStale(t *testing.T) {
	eachProfile(t, testAffectedRowsNotStale)
}

func testAffectedRowsNotStale(t *testing.T, lib *capi.Lib) {
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	run := func(sql string, args ...engine.Value) engine.ExecResult {
		t.Helper()
		res, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, Args: args}, nil)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return res
	}
	run("CREATE TABLE t (x)")
	if r := run("INSERT INTO t VALUES (1),(2),(3)"); r.AffectedRowCount != 3 {
		t.Fatalf("insert affected = %d", r.AffectedRowCount)
	}
	for _, sql := range []string{"CREATE TABLE u (y)", "SELECT * FROM t", "CREATE INDEX i ON t(x)", "UPDATE t SET x = 9 WHERE x = 100", "BEGIN", "COMMIT"} {
		if r := run(sql); r.AffectedRowCount != 0 || r.LastInsertRowID != nil {
			t.Errorf("%s: result = %+v, want no affected rows", sql, r)
		}
	}
	// Empty text and blob bind as values, not NULL.
	run("INSERT INTO u VALUES (?)", engine.Value{Kind: engine.KindText})
	run("INSERT INTO u VALUES (?)", engine.Value{Kind: engine.KindBlob})
	col := &rowCount{}
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT typeof(y), length(y) FROM u", WantRows: true}, col); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(col.rows, ","); got != "text:0,blob:0" {
		t.Errorf("empty values = %s", got)
	}
}

type rowCount struct{ rows []string }

func (r *rowCount) Begin([]engine.Col) error { return nil }
func (r *rowCount) Row(v []engine.Value) error {
	r.rows = append(r.rows, fmt.Sprintf("%s:%d", v[0].Text, v[1].Int))
	return nil
}
