package ffi

import (
	"path/filepath"
	"strings"
	"testing"
)

func openConn(t *testing.T) Connection {
	t.Helper()
	Init()
	db, err := DatabaseNew(DatabaseConfig{Path: filepath.Join(t.TempDir(), "a.db")})
	if err != nil {
		t.Fatalf("DatabaseNew: %v", err)
	}
	if err := DatabaseOpen(db); err != nil {
		t.Fatalf("DatabaseOpen: %v", err)
	}
	conn, err := DatabaseConnect(db)
	if err != nil {
		t.Fatalf("DatabaseConnect: %v", err)
	}
	t.Cleanup(func() {
		_ = ConnectionClose(conn)
		ConnectionDeinit(conn)
		DatabaseDeinit(db)
	})
	return conn
}

func stepAll(t *testing.T, stmt Statement) StatusCode {
	t.Helper()
	for {
		st, err := StatementStep(stmt)
		if err != nil {
			t.Fatalf("step: %v", err)
		}
		if st == StatusIO {
			if err := StatementRunIO(stmt); err != nil {
				t.Fatalf("run io: %v", err)
			}
			continue
		}
		return st
	}
}

func TestOpenPrepareStep(t *testing.T) {
	conn := openConn(t)

	stmt, err := ConnectionPrepareSingle(conn, "SELECT 42, 'x', NULL")
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if st := stepAll(t, stmt); st != StatusRow {
		t.Fatalf("status = %d, want row", st)
	}
	if got := StatementRowValueInt(stmt, 0); got != 42 {
		t.Errorf("col0 = %d, want 42", got)
	}
	if got := StatementRowValueText(stmt, 1); got != "x" {
		t.Errorf("col1 = %q, want x", got)
	}
	if got := StatementRowValueKind(stmt, 2); got != TypeNull {
		t.Errorf("col2 kind = %d, want null", got)
	}
	if err := StatementFinalize(stmt); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	StatementDeinit(stmt)

	if !ConnectionGetAutocommit(conn) {
		t.Fatal("autocommit should be true initially")
	}
	begin, err := ConnectionPrepareSingle(conn, "BEGIN")
	if err != nil {
		t.Fatalf("prepare BEGIN: %v", err)
	}
	if st := stepAll(t, begin); st != StatusDone {
		t.Fatalf("BEGIN status = %d, want done", st)
	}
	_ = StatementFinalize(begin)
	StatementDeinit(begin)
	if ConnectionGetAutocommit(conn) {
		t.Fatal("autocommit should be false after BEGIN")
	}
}

func TestPrepareFirstTail(t *testing.T) {
	conn := openConn(t)
	sql := "SELECT 1; SELECT 2;  -- c"

	first, off, err := ConnectionPrepareFirst(conn, sql)
	if err != nil {
		t.Fatalf("prepare first: %v", err)
	}
	if first == nil {
		t.Fatal("first statement is nil")
	}
	if st := stepAll(t, first); st != StatusRow || StatementRowValueInt(first, 0) != 1 {
		t.Fatalf("first statement did not return 1")
	}
	_ = StatementFinalize(first)
	StatementDeinit(first)

	tail := sql[off:]
	if !strings.HasPrefix(strings.TrimSpace(tail), "SELECT 2") {
		t.Fatalf("tail %q does not start with SELECT 2", tail)
	}
	second, off2, err := ConnectionPrepareFirst(conn, tail)
	if err != nil {
		t.Fatalf("prepare second: %v", err)
	}
	if second == nil {
		t.Fatal("second statement is nil")
	}
	if st := stepAll(t, second); st != StatusRow || StatementRowValueInt(second, 0) != 2 {
		t.Fatalf("second statement did not return 2")
	}
	_ = StatementFinalize(second)
	StatementDeinit(second)

	rest := tail[off2:]
	last, _, err := ConnectionPrepareFirst(conn, rest)
	if err != nil {
		t.Fatalf("prepare remainder %q: %v", rest, err)
	}
	if last != nil {
		t.Fatalf("remainder %q produced a statement, want nil", rest)
	}
}
