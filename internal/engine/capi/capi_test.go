package capi_test

import (
	"context"
	"errors"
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

func TestExecuteTailErrors(t *testing.T) {
	eachProfile(t, testExecuteTailErrors)
}

func testExecuteTailErrors(t *testing.T, lib *capi.Lib) {
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	exec := func(sql string) error {
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: sql}, nil)
		return err
	}

	var ee *engine.Error
	for _, sql := range []string{
		"SELECT 1; SELEC 2",
		"CREATE TABLE t(x); INSERT INTO t VALUES(1)",
		"SELECT 1; SELECT * FROM nosuch",
	} {
		err := exec(sql)
		if !errors.As(err, &ee) || ee.Code != "SQL_MANY_STATEMENTS" {
			t.Errorf("%q: err = %v, want SQL_MANY_STATEMENTS", sql, err)
		}
	}
	err = exec("SELECT 1; SELEC 2")
	if !errors.As(err, &ee) || !strings.Contains(ee.Message, "SELEC") {
		t.Errorf("SELECT 1; SELEC 2: err = %v, want message naming SELEC", err)
	}
	var n int
	_, err = c.Execute(context.Background(), engine.Stmt{SQL: "SELECT count(*) FROM sqlite_master WHERE name = 't'", WantRows: true}, firstIntSink{&n})
	if err != nil || n != 0 {
		t.Errorf("table t: err = %v, rows with value = %d, want table not created", err, n)
	}

	err = exec("SELECT 1; SELECT 2")
	if !errors.As(err, &ee) || ee.Code != "SQL_MANY_STATEMENTS" {
		t.Errorf("SELECT 1; SELECT 2: err = %v, want SQL_MANY_STATEMENTS", err)
	}

	for _, sql := range []string{"SELECT 1; -- x", "SELECT 1;  "} {
		if err := exec(sql); err != nil {
			t.Errorf("%q: %v", sql, err)
		}
	}
}

// firstIntSink stores the first column of the first row.
type firstIntSink struct{ n *int }

func (firstIntSink) Begin([]engine.Col) error { return nil }
func (s firstIntSink) Row(v []engine.Value) error {
	*s.n = int(v[0].Int)
	return nil
}
