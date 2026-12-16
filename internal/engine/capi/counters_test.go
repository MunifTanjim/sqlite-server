package capi_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
)

type countSink struct{ n int }

func (s *countSink) Begin([]engine.Col) error { return nil }
func (s *countSink) Row([]engine.Value) error { s.n++; return nil }

func newConn(t *testing.T, lib *capi.Lib) engine.Conn {
	t.Helper()
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func mustExec(t *testing.T, c engine.Conn, sql string) engine.ExecResult {
	t.Helper()
	res, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, &countSink{})
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return res
}

func TestCounters(t *testing.T) { eachProfile(t, testCounters) }

func testCounters(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	mustExec(t, c, "CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
	var written uint64
	for range 1000 {
		written += mustExec(t, c, "INSERT INTO t(v) VALUES (1)").RowsWritten
	}
	if written != 1000 {
		t.Errorf("RowsWritten sum = %d, want 1000", written)
	}
	sink := &countSink{}
	res, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT count(*) FROM t", WantRows: true}, sink)
	if err != nil {
		t.Fatal(err)
	}
	if sink.n != 1 || res.RowsRead < 1000 {
		t.Errorf("rows = %d, RowsRead = %d, want 1 row and >= 1000", sink.n, res.RowsRead)
	}
	t.Logf("count(*): RowsRead=%d RowsWritten=%d", res.RowsRead, res.RowsWritten)

	seq, err := c.ExecuteSequence(context.Background(), "INSERT INTO t(v) VALUES (1); INSERT INTO t(v) VALUES (2);", nil)
	if err != nil {
		t.Fatal(err)
	}
	if seq.RowsWritten != 2 {
		t.Errorf("sequence RowsWritten = %d, want 2", seq.RowsWritten)
	}
}

const longQuery = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c"

func TestInterrupt(t *testing.T) { eachProfile(t, testInterrupt) }

func testInterrupt(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Execute(ctx, engine.Stmt{SQL: longQuery, WantRows: true}, &countSink{})
	if d := time.Since(start); d > time.Second {
		t.Errorf("took %v, want < 1s", d)
	}
	var ee *engine.Error
	if !errors.As(err, &ee) || ee.Code != "SQLITE_INTERRUPT" {
		t.Fatalf("err = %v, want SQLITE_INTERRUPT", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want errors.Is DeadlineExceeded", err)
	}
	mustExec(t, c, "SELECT 1")
}

func TestInterruptCanceled(t *testing.T) { eachProfile(t, testInterruptCanceled) }

func testInterruptCanceled(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	_, err := c.ExecuteSequence(ctx, longQuery, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want Canceled", err)
	}
	mustExec(t, c, "SELECT 1")
}

func TestInterruptInTransaction(t *testing.T) { eachProfile(t, testInterruptInTransaction) }

func testInterruptInTransaction(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	mustExec(t, c, "CREATE TABLE t(v)")
	mustExec(t, c, "BEGIN")
	mustExec(t, c, "INSERT INTO t VALUES (1)")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Execute(ctx, engine.Stmt{SQL: longQuery, WantRows: true}, &countSink{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	auto := c.IsAutocommit()
	_, cerr := c.Execute(context.Background(), engine.Stmt{SQL: "COMMIT"}, nil)
	t.Logf("IsAutocommit = %v, COMMIT err = %v", auto, cerr)
	if auto && cerr == nil {
		t.Error("IsAutocommit true but COMMIT succeeded")
	}
	if !auto && cerr != nil {
		t.Errorf("IsAutocommit false but COMMIT failed: %v", cerr)
	}
	mustExec(t, c, "SELECT 1")
}

// A cancellation that arrives after a call returned must not interrupt a
// later statement on the same connection.
func TestCancelAfterReturn(t *testing.T) { eachProfile(t, testCancelAfterReturn) }

func testCancelAfterReturn(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	for range 200 {
		ctx, cancel := context.WithCancel(context.Background())
		_, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT 1", WantRows: true}, &countSink{})
		cancel()
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		mustExec(t, c, "SELECT 1")
	}
}

// Cancelling while a fast statement finishes must leave the connection usable.
func TestCancelRacesCompletion(t *testing.T) { eachProfile(t, testCancelRacesCompletion) }

func testCancelRacesCompletion(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	mustExec(t, c, "CREATE TABLE t(v)")
	for i := range 2000 {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Duration(i%50) * time.Microsecond)
			cancel()
		}()
		_, err := c.Execute(ctx, engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		mustExec(t, c, "SELECT 1")
	}
}

func TestCountersOnError(t *testing.T) { eachProfile(t, testCountersOnError) }

func testCountersOnError(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	mustExec(t, c, "CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
	mustExec(t, c, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000) INSERT INTO t(v) SELECT x FROM c")
	q := "SELECT count(*) FROM t a, t b, t c"
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	res, err := c.Execute(ctx, engine.Stmt{SQL: q, WantRows: true}, &countSink{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if res.RowsRead == 0 {
		t.Errorf("RowsRead = 0 on interrupted statement, want > 0")
	}
	seq, err := c.ExecuteSequence(ctx2(t), "INSERT INTO t(v) VALUES (0); "+q, nil)
	if err == nil {
		t.Fatal("want error")
	}
	if seq.RowsWritten != 1 || seq.RowsRead == 0 {
		t.Errorf("sequence on error: %+v, want RowsWritten 1 and RowsRead > 0", seq)
	}
}

func ctx2(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

// An interrupt racing with the final step must not fail the next statement.
func TestStaleInterruptCleared(t *testing.T) { eachProfile(t, testStaleInterruptCleared) }

func testStaleInterruptCleared(t *testing.T, lib *capi.Lib) {
	c := newConn(t, lib)
	mustExec(t, c, "CREATE TABLE t(v)")
	mustExec(t, c, "INSERT INTO t VALUES (1),(2),(3)")
	for i := range 5000 {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Duration(i%30) * time.Microsecond)
			cancel()
		}()
		_, _ = c.Execute(ctx, engine.Stmt{SQL: "SELECT v FROM t", WantRows: true}, &countSink{})
		cancel()
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT 1", WantRows: true}, &countSink{}); err != nil {
			t.Fatalf("iteration %d: next statement failed: %v", i, err)
		}
	}
}
