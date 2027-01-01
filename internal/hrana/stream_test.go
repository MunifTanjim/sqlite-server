package hrana

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
)

func newTestStream(t *testing.T, o StreamOptions) *Stream {
	t.Helper()
	db, err := enginetest.Engine(t).Open(filepath.Join(t.TempDir(), "data.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewStream(conn, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func sp(s string) *string  { return &s }
func u32(n uint32) *uint32 { return &n }

func stmt(sql string, args ...Value) Stmt { return Stmt{SQL: &sql, Args: args} }
func execReq(sql string, args ...Value) StreamRequest {
	st := stmt(sql, args...)
	return StreamRequest{Type: "execute", Stmt: &st}
}
func intV(s string) Value  { return Value{Type: "integer", Integer: s} }
func textV(s string) Value { return Value{Type: "text", Text: s} }

func mustOK(t *testing.T, r StreamResult) *StreamResponse {
	t.Helper()
	if r.Type != "ok" {
		t.Fatalf("want ok, got error %+v", r.Error)
	}
	return r.Response
}

func wantErrCode(t *testing.T, r StreamResult, code string) {
	t.Helper()
	if r.Type != "error" || r.Error == nil || r.Error.Code != code {
		t.Fatalf("want error %s, got %+v (%+v)", code, r, r.Error)
	}
}

func batchReq(steps ...BatchStep) StreamRequest {
	return StreamRequest{Type: "batch", Batch: &Batch{Steps: steps}}
}

func step(sql string, c *BatchCond) BatchStep { return BatchStep{Condition: c, Stmt: stmt(sql)} }
func okC(i uint32) *BatchCond                 { return &BatchCond{Type: "ok", Step: u32(i)} }
func errC(i uint32) *BatchCond                { return &BatchCond{Type: "error", Step: u32(i)} }

func count(t *testing.T, s *Stream, sql string) string {
	t.Helper()
	r := mustOK(t, s.Handle(context.Background(), execReq(sql))).Result.(*StmtResult)
	return r.Rows[0][0].Integer
}

func TestExecuteCRUD(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")))
	r := mustOK(t, s.Handle(ctx, execReq("INSERT INTO t(v) VALUES (?)", textV("a")))).Result.(*StmtResult)
	if r.AffectedRowCount != 1 || r.LastInsertRowID == nil || *r.LastInsertRowID != "1" {
		t.Fatalf("insert result: %+v", r)
	}
	r = mustOK(t, s.Handle(ctx, execReq("SELECT id, v FROM t"))).Result.(*StmtResult)
	if len(r.Cols) != 2 || r.Cols[0].Name != "id" || len(r.Rows) != 1 || r.Rows[0][1].Text != "a" || r.Rows[0][0].Integer != "1" {
		t.Fatalf("select result: %+v", r)
	}
	if _, err := json.Marshal(r); err != nil {
		t.Fatal(err)
	}
}

func TestBatchTransactionPattern(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")))

	mk := func(stmts ...string) StreamRequest {
		steps := []BatchStep{step("BEGIN", nil)}
		for i, q := range stmts {
			steps = append(steps, step(q, okC(uint32(i))))
		}
		n := uint32(len(stmts))
		steps = append(steps, step("COMMIT", okC(n)))
		steps = append(steps, step("ROLLBACK", &BatchCond{Type: "not", Cond: okC(n + 1)}))
		return batchReq(steps...)
	}

	br := mustOK(t, s.Handle(ctx, mk("INSERT INTO t(v) VALUES ('a')", "INSERT INTO t(v) VALUES ('b')"))).Result.(BatchResult)
	for i, e := range br.StepErrors {
		if e != nil && i != 4 {
			t.Fatalf("step %d error %+v", i, e)
		}
	}
	if count(t, s, "SELECT count(*) FROM t") != "2" {
		t.Fatal("commit did not persist")
	}

	br = mustOK(t, s.Handle(ctx, mk("INSERT INTO t(v) VALUES ('c')", "INSERT INTO t(v) VALUES ('a')", "INSERT INTO t(v) VALUES ('d')"))).Result.(BatchResult)
	if br.StepErrors[2] == nil {
		t.Fatalf("expected constraint error at step 2: %+v", br.StepErrors)
	}
	if br.StepResults[3] != nil || br.StepErrors[3] != nil || br.StepResults[4] != nil || br.StepErrors[4] != nil {
		t.Fatal("skipped steps must be null/null")
	}
	if br.StepResults[5] == nil {
		t.Fatal("rollback did not run")
	}
	if count(t, s, "SELECT count(*) FROM t") != "2" {
		t.Fatal("rollback did not discard")
	}
	if !s.conn.IsAutocommit() {
		t.Fatal("transaction left open")
	}
}

func TestConditionsAll(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	steps := []BatchStep{
		step("SELECT 1", nil),                                   // 0 ok
		step("SELECT * FROM nope", nil),                         // 1 error
		step("SELECT 2", okC(0)),                                // 2 runs
		step("SELECT 3", okC(1)),                                // 3 skipped
		step("SELECT 4", errC(1)),                               // 4 runs
		step("SELECT 5", errC(0)),                               // 5 skipped
		step("SELECT 6", &BatchCond{Type: "not", Cond: okC(1)}), // 6 runs
		step("SELECT 7", &BatchCond{Type: "and", Conds: []BatchCond{*okC(0), *errC(1)}}), // 7 runs
		step("SELECT 8", &BatchCond{Type: "and", Conds: []BatchCond{*okC(0), *okC(1)}}),  // 8 skipped
		step("SELECT 9", &BatchCond{Type: "or", Conds: []BatchCond{*okC(1), *okC(0)}}),   // 9 runs
		step("SELECT 10", &BatchCond{Type: "or", Conds: []BatchCond{*okC(1), *errC(0)}}), // 10 skipped
		step("SELECT 11", &BatchCond{Type: "is_autocommit"}),                             // 11 runs
		step("BEGIN", nil), // 12
		step("SELECT 13", &BatchCond{Type: "is_autocommit"}),                                // 13 skipped
		step("SELECT 14", &BatchCond{Type: "not", Cond: &BatchCond{Type: "is_autocommit"}}), // 14 runs
		step("ROLLBACK", nil),
	}
	br := mustOK(t, s.Handle(ctx, batchReq(steps...))).Result.(BatchResult)
	ran := map[int]bool{0: true, 2: true, 4: true, 6: true, 7: true, 9: true, 11: true, 12: true, 14: true, 15: true}
	for i := range steps {
		if i == 1 {
			if br.StepErrors[1] == nil || br.StepResults[1] != nil {
				t.Fatalf("step 1 should error")
			}
			continue
		}
		if ran[i] != (br.StepResults[i] != nil) || br.StepErrors[i] != nil {
			t.Fatalf("step %d: ran=%v result=%v err=%v", i, ran[i], br.StepResults[i], br.StepErrors[i])
		}
	}
}

func TestSequence(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	sql := "CREATE TABLE a(x); VACUUM INTO 'x'; CREATE TABLE c(x)"
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &sql}), "BLOCKED")
	if count(t, s, "SELECT count(*) FROM sqlite_schema WHERE name='a'") != "1" {
		t.Fatal("first statement should have run")
	}
	if count(t, s, "SELECT count(*) FROM sqlite_schema WHERE name='c'") != "0" {
		t.Fatal("third statement must not run")
	}
	ok := "CREATE TABLE d(x); CREATE TABLE e(x); INSERT INTO d VALUES (1)"
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &ok}))
	if count(t, s, "SELECT count(*) FROM d") != "1" {
		t.Fatal("sequence did not run")
	}
}

func TestPolicyOnEveryPath(t *testing.T) {
	wd := t.TempDir()
	old, _ := os.Getwd()
	if err := os.Chdir(wd); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(old) })
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	v := "VACUUM INTO 'x'"
	wantErrCode(t, s.Handle(ctx, execReq(v)), "BLOCKED")
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &v}), "BLOCKED")
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "describe", SQL: &v}), "BLOCKED")
	sid := int32(7)
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "store_sql", SQL: &v, SQLID: &sid}))
	byID := Stmt{SQLID: &sid}
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "execute", Stmt: &byID}), "BLOCKED")
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQLID: &sid}), "BLOCKED")
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "describe", SQLID: &sid}), "BLOCKED")
	br := mustOK(t, s.Handle(ctx, batchReq(BatchStep{Stmt: byID}))).Result.(BatchResult)
	if br.StepErrors[0] == nil || br.StepErrors[0].Code != "BLOCKED" {
		t.Fatalf("batch by id: %+v", br.StepErrors[0])
	}
	br = mustOK(t, s.Handle(ctx, batchReq(step(v, nil)))).Result.(BatchResult)
	if br.StepErrors[0] == nil || br.StepErrors[0].Code != "BLOCKED" {
		t.Fatalf("batch: %+v", br.StepErrors[0])
	}
	var entries []CursorEntry
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step(v, nil)}}, func(e CursorEntry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil || len(entries) != 1 || entries[0].Type != "step_error" || entries[0].Error.Code != "BLOCKED" {
		t.Fatalf("cursor: %v %+v", err, entries)
	}
	if _, err := os.Stat(filepath.Join(wd, "x")); err == nil {
		t.Fatal("file x created")
	}
}

func TestReadOnlyStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	db, err := enginetest.Engine(t).Open(path, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, _ := db.Connect()
	w, _ := NewStream(conn, StreamOptions{})
	defer w.Close()
	ctx := context.Background()
	mustOK(t, w.Handle(ctx, execReq("CREATE TABLE t(x)")))

	rconn, _ := db.Connect()
	s, err := NewStream(rconn, StreamOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if r := s.Handle(ctx, execReq("INSERT INTO t VALUES (1)")); r.Type != "error" {
		t.Fatal("insert should fail")
	}
	wantErrCode(t, s.Handle(ctx, execReq("PRAGMA query_only = 0")), "BLOCKED")
	wantErrCode(t, s.Handle(ctx, execReq("BEGIN IMMEDIATE")), "BLOCKED")
	wantErrCode(t, s.Handle(ctx, execReq("begin exclusive transaction")), "BLOCKED")
	hidden := "SELECT 1; INSERT INTO t VALUES (2)"
	if r := s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &hidden}); r.Type != "error" {
		t.Fatal("hidden insert should fail")
	}
	mustOK(t, s.Handle(ctx, execReq("SELECT * FROM t")))
	if count(t, w, "SELECT count(*) FROM t") != "0" {
		t.Fatal("something was committed")
	}
}

func TestStoredSQL(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	id := int32(1)
	store := StreamRequest{Type: "store_sql", SQL: sp("SELECT 42"), SQLID: &id}
	mustOK(t, s.Handle(ctx, store))
	if !s.HasState() {
		t.Fatal("HasState should be true with stored sql")
	}
	wantErrCode(t, s.Handle(ctx, store), "SQL_INPUT_ERROR")
	st := Stmt{SQLID: &id}
	r := mustOK(t, s.Handle(ctx, StreamRequest{Type: "execute", Stmt: &st})).Result.(*StmtResult)
	if r.Rows[0][0].Integer != "42" {
		t.Fatalf("%+v", r.Rows)
	}
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "close_sql", SQLID: &id}))
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "close_sql", SQLID: &id}))
	if s.HasState() {
		t.Fatal("HasState should be false")
	}
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "execute", Stmt: &st}), "SQL_INPUT_ERROR")
}

func TestGetAutocommit(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	get := func() bool {
		return *mustOK(t, s.Handle(ctx, StreamRequest{Type: "get_autocommit"})).IsAutocommit
	}
	if !get() {
		t.Fatal("want true")
	}
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	if get() {
		t.Fatal("want false")
	}
	if !s.HasState() {
		t.Fatal("HasState in transaction")
	}
}

func fill(t *testing.T, s *Stream) {
	t.Helper()
	mustOK(t, s.Handle(context.Background(), execReq("CREATE TABLE big(v TEXT)")))
	pad := strings.Repeat("x", 100)
	mustOK(t, s.Handle(context.Background(), execReq(
		"WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<1000) INSERT INTO big SELECT ? FROM c", textV(pad))))
}

func TestResponseCap(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1024})
	fill(t, s)
	ctx := context.Background()
	r := s.Handle(ctx, execReq("SELECT v FROM big"))
	wantErrCode(t, r, "RESPONSE_TOO_LARGE")
	if !strings.Contains(r.Error.Message, "1024") || !strings.Contains(r.Error.Message, "cursor") {
		t.Fatalf("message: %q", r.Error.Message)
	}
	s.ResetBudget()
	rows := 0
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step("SELECT v FROM big", nil)}}, func(e CursorEntry) error {
		if e.Type == "row" {
			rows++
		}
		return nil
	})
	if err != nil || rows != 1000 {
		t.Fatalf("cursor rows=%d err=%v", rows, err)
	}
}

func TestCursorEntries(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	b := Batch{Steps: []BatchStep{
		step("INSERT INTO t VALUES (1),(2)", nil),
		step("SELECT x FROM t", okC(0)),
		step("SELECT * FROM nope", nil),
		step("SELECT 99", okC(2)),
		step("SELECT 100", errC(2)),
	}}
	var types []string
	var steps []uint32
	err := s.Cursor(ctx, b, func(e CursorEntry) error {
		types = append(types, e.Type)
		if e.Step != nil {
			steps = append(steps, *e.Step)
		}
		if _, err := json.Marshal(e); err != nil {
			t.Fatal(err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "step_begin step_end step_begin row row step_end step_error step_begin row step_end"
	if got := strings.Join(types, " "); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	wantSteps := []uint32{0, 1, 2, 4}
	if len(steps) != len(wantSteps) {
		t.Fatalf("steps %v", steps)
	}
	for i := range steps {
		if steps[i] != wantSteps[i] {
			t.Fatalf("steps %v", steps)
		}
	}
}

func TestResponseCapDoesNotHideWrites(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1024})
	fill(t, s)
	ctx := context.Background()
	s.ResetBudget()
	r := s.Handle(ctx, execReq("DELETE FROM big RETURNING v"))
	wantErrCode(t, r, "RESPONSE_TOO_LARGE")
	if !strings.Contains(r.Error.Message, "1024") || !strings.Contains(r.Error.Message, "cursor") || !strings.Contains(r.Error.Message, "completion") {
		t.Fatalf("message: %q", r.Error.Message)
	}
	s.ResetBudget()
	if count(t, s, "SELECT count(*) FROM big") != "0" {
		t.Fatal("delete should have been applied")
	}
}

func TestBudgetAcrossRequests(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1500})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE b(v TEXT)")))
	pad := strings.Repeat("y", 100)
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO b VALUES (?),(?),(?),(?),(?),(?),(?),(?),(?),(?)",
		textV(pad), textV(pad), textV(pad), textV(pad), textV(pad), textV(pad), textV(pad), textV(pad), textV(pad), textV(pad))))
	s.ResetBudget()
	mustOK(t, s.Handle(ctx, execReq("SELECT v FROM b LIMIT 7")))
	wantErrCode(t, s.Handle(ctx, execReq("SELECT v FROM b LIMIT 7")), "RESPONSE_TOO_LARGE")
	s.ResetBudget()
	mustOK(t, s.Handle(ctx, execReq("SELECT v FROM b LIMIT 7")))
}

func TestCursorMidStreamError(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE m(x)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO m VALUES (1),(2),(3),(4)")))
	b := Batch{Steps: []BatchStep{step("SELECT CASE WHEN x > 2 THEN abs(-9223372036854775807-1) ELSE x END FROM m", nil)}}
	var types []string
	if err := s.Cursor(ctx, b, func(e CursorEntry) error { types = append(types, e.Type); return nil }); err != nil {
		t.Fatal(err)
	}
	t.Log(strings.Join(types, " "))
	if got := strings.Join(types, " "); got != "step_begin row row step_error" {
		t.Fatalf("got %s", got)
	}
}

func TestTempObjectsBlockedOnEveryPath(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TEMP TABLE tt(a)",
		"CREATE TABLE temp.tt(a)",
		`CREATE TABLE "temp".tt(a)`,
	} {
		wantErrCode(t, s.Handle(ctx, execReq(sql)), "BLOCKED")
		br := mustOK(t, s.Handle(ctx, batchReq(step(sql, nil)))).Result.(BatchResult)
		if br.StepErrors[0] == nil || br.StepErrors[0].Code != "BLOCKED" {
			t.Fatalf("batch %q: %+v", sql, br.StepErrors[0])
		}
		seq := "SELECT 1; " + sql
		wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}), "BLOCKED")
		var entries []CursorEntry
		err := s.Cursor(ctx, Batch{Steps: []BatchStep{step(sql, nil)}}, func(e CursorEntry) error {
			entries = append(entries, e)
			return nil
		})
		if err != nil || len(entries) != 1 || entries[0].Type != "step_error" || entries[0].Error.Code != "BLOCKED" {
			t.Fatalf("cursor %q: %v %+v", sql, err, entries)
		}
	}
	if n := count(t, s, "SELECT count(*) FROM sqlite_temp_master"); n != "0" {
		t.Fatalf("temp objects created: %s", n)
	}
}

func TestEstimateSizeIsUpperBound(t *testing.T) {
	for _, text := range []string{
		"plain", "\xff\xfe\xfd", "a\x80b", "  ", "<>&\"\\\n\x01", "héllo 世界", "\xe4\xb8",
	} {
		row := []engine.Value{{Kind: engine.KindText, Text: text}}
		b, err := json.Marshal([]Value{ValueFromEngine(row[0])})
		if err != nil {
			t.Fatal(err)
		}
		if est := estimateSize(row); est < len(b) {
			t.Errorf("estimateSize(%q) = %d, encoded %d bytes: %s", text, est, len(b), b)
		}
	}
}

func TestResponseCapSkipsHugeValue(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1 << 20})
	ctx := context.Background()
	const n = 64 << 20
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	r := s.Handle(ctx, execReq("SELECT randomblob(?)", intV("67108864")))
	runtime.ReadMemStats(&after)
	wantErrCode(t, r, "RESPONSE_TOO_LARGE")
	if d := after.TotalAlloc - before.TotalAlloc; d > n/8 {
		t.Fatalf("allocated %d bytes for an over-cap %d-byte value", d, n)
	}
	s.ResetBudget()
	r = s.Handle(ctx, execReq("SELECT randomblob(?)", intV("67108864")))
	wantErrCode(t, r, "RESPONSE_TOO_LARGE")
}

func TestCursorRowCap(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1 << 20})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE c(v BLOB)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO c VALUES (x'01'), (randomblob(67108864)), (x'02')")))
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var types []string
	var stepErr *Error
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{
		step("DELETE FROM c RETURNING v", nil),
		step("SELECT count(*) FROM c", nil),
	}}, func(e CursorEntry) error {
		types = append(types, e.Type)
		if e.Type == "step_error" {
			stepErr = e.Error
		}
		return nil
	})
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(types, " "); got != "step_begin row step_error step_begin row step_end" {
		t.Fatalf("entries: %s", got)
	}
	if stepErr.Code != "RESPONSE_TOO_LARGE" || !strings.Contains(stepErr.Message, "completion") {
		t.Fatalf("step error: %+v", stepErr)
	}
	if d := after.TotalAlloc - before.TotalAlloc; d > 8<<20 {
		t.Fatalf("allocated %d bytes for an over-cap row", d)
	}
	if count(t, s, "SELECT count(*) FROM c") != "0" {
		t.Fatal("delete should have run to completion")
	}
}

const longCount = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c"

func newCapiStream(t *testing.T, o StreamOptions) *Stream {
	t.Helper()
	lib, err := capi.Load(enginetest.LibPath(t, "turso"), capi.ProfileTurso)
	if err != nil {
		t.Fatal(err)
	}
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "data.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewStream(conn, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

const timeoutMsg = "statement timed out after 200ms"

func wantTimeout(t *testing.T, e *Error) {
	t.Helper()
	if e == nil || e.Code != "SQLITE_INTERRUPT" || e.Message != timeoutMsg {
		t.Fatalf("want timeout error, got %+v", e)
	}
}

func TestStatementTimeout(t *testing.T) {
	s := newCapiStream(t, StreamOptions{StatementTimeout: 200 * time.Millisecond})
	ctx := context.Background()
	start := time.Now()
	r := s.Handle(ctx, execReq(longCount))
	if d := time.Since(start); d > time.Second {
		t.Errorf("took %s, want under 1s", d)
	}
	if r.Type != "error" {
		t.Fatalf("want error, got %+v", r)
	}
	wantTimeout(t, r.Error)
	if got := count(t, s, "SELECT 1"); got != "1" {
		t.Errorf("next statement = %s", got)
	}
}

func TestStatementTimeoutBatchSequenceCursor(t *testing.T) {
	s := newCapiStream(t, StreamOptions{StatementTimeout: 200 * time.Millisecond})
	ctx := context.Background()

	br := mustOK(t, s.Handle(ctx, batchReq(step("SELECT 1", nil), step(longCount, nil), step("SELECT 2", nil)))).Result.(BatchResult)
	if br.StepResults[0] == nil || br.StepResults[2] == nil {
		t.Errorf("steps around the timeout must succeed: %+v", br)
	}
	wantTimeout(t, br.StepErrors[1])

	seq := longCount + "; SELECT 1"
	r := s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq})
	if r.Type != "error" {
		t.Fatalf("sequence: want error, got %+v", r)
	}
	wantTimeout(t, r.Error)

	var entries []CursorEntry
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step(longCount, nil), step("SELECT 3", nil)}}, func(e CursorEntry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var sawTimeout, sawEnd bool
	for _, e := range entries {
		if e.Type == "step_error" && e.Error != nil && e.Error.Code == "SQLITE_INTERRUPT" && e.Error.Message == timeoutMsg {
			sawTimeout = true
		}
		if e.Type == "step_end" {
			sawEnd = true
		}
	}
	if !sawTimeout || !sawEnd {
		t.Errorf("cursor entries: timeout=%v end=%v: %+v", sawTimeout, sawEnd, entries)
	}
}

func TestParentCancelIsNotTimeout(t *testing.T) {
	s := newCapiStream(t, StreamOptions{StatementTimeout: time.Minute})
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	r := s.Handle(ctx, execReq(longCount))
	if r.Type != "error" || r.Error == nil {
		t.Fatalf("want error, got %+v", r)
	}
	if strings.Contains(r.Error.Message, "timed out") {
		t.Errorf("client cancel reported as timeout: %+v", r.Error)
	}
}

// lateConn runs the statement, then waits for the context deadline before
// returning, so the error reaches the caller after the deadline has passed.
type lateConn struct{ engine.Conn }

func (c lateConn) Execute(ctx context.Context, st engine.Stmt, sink engine.RowSink) (engine.ExecResult, error) {
	res, err := c.Conn.Execute(context.Background(), st, sink)
	<-ctx.Done()
	return res, err
}

func TestTimeoutNotReportedForOtherErrors(t *testing.T) {
	base := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, base.Handle(ctx, execReq("CREATE TABLE u(v TEXT UNIQUE)")))
	mustOK(t, base.Handle(ctx, execReq("INSERT INTO u VALUES ('a')")))
	s := &Stream{conn: lateConn{base.conn}, opts: StreamOptions{StatementTimeout: 20 * time.Millisecond, MaxResponseBytes: 1 << 20},
		storedSQL: map[int32]string{}, budget: 1 << 20}
	r := s.Handle(ctx, execReq("INSERT INTO u VALUES ('a')"))
	if r.Type != "error" || r.Error == nil {
		t.Fatalf("want error, got %+v", r)
	}
	if strings.Contains(r.Error.Message, "timed out") || r.Error.Code == "SQLITE_INTERRUPT" {
		t.Fatalf("constraint error mislabeled as timeout: %+v", r.Error)
	}
}

// SQL with a NUL byte is rejected before it reaches the engine, which would
// otherwise stop reading at the NUL and silently skip the rest.
func TestSQLWithNULRejected(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE n(x)")))
	bad := "INSERT INTO n VALUES (1);\x00 INSERT INTO n VALUES (2)"
	one := "SELECT 1\x00"
	wantErrCode(t, s.Handle(ctx, execReq(one)), "SQL_INPUT_ERROR")
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &bad}), "SQL_INPUT_ERROR")
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "describe", SQL: &one}), "SQL_INPUT_ERROR")
	br := mustOK(t, s.Handle(ctx, batchReq(step(one, nil)))).Result.(BatchResult)
	if br.StepErrors[0] == nil || br.StepErrors[0].Code != "SQL_INPUT_ERROR" {
		t.Fatalf("batch: %+v", br.StepErrors[0])
	}
	sid := int32(3)
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "store_sql", SQL: &bad, SQLID: &sid}))
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQLID: &sid}), "SQL_INPUT_ERROR")
	if got := count(t, s, "SELECT count(*) FROM n"); got != "0" {
		t.Fatalf("count = %s, want 0", got)
	}
}

// recordConn records Close and Discard without closing the inner connection.
type recordConn struct {
	engine.Conn
	closed, discarded int
}

func (c *recordConn) Close() error   { c.closed++; return nil }
func (c *recordConn) Discard() error { c.discarded++; return nil }

func newRecordStream(t *testing.T, o StreamOptions) (*Stream, *recordConn) {
	t.Helper()
	db, err := enginetest.Engine(t).Open(filepath.Join(t.TempDir(), "data.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	inner, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { inner.Close() })
	rc := &recordConn{Conn: inner}
	s, err := NewStream(rc, o)
	if err != nil {
		t.Fatal(err)
	}
	return s, rc
}

// innerInt runs sql as the server would, leaving c in engine.AccessServer.
func innerInt(t *testing.T, c engine.Conn, sql string) string {
	t.Helper()
	setAccess(c, engine.AccessServer)
	sink := &collectSink{s: &Stream{budget: 1 << 20}}
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, sink); err != nil {
		t.Fatal(err)
	}
	return sink.rows[0][0].Integer
}

func TestStreamDiscardsChangedConnection(t *testing.T) {
	for name, req := range map[string]StreamRequest{
		"execute":  execReq("PRAGMA foreign_keys = 1"),
		"batch":    batchReq(step("PRAGMA defer_foreign_keys = 1", nil)),
		"sequence": {Type: "sequence", SQL: sp("SELECT 1; PRAGMA foreign_keys = 1")},
		// Preparing the statement applies the pragma.
		"describe": {Type: "describe", SQL: sp("PRAGMA foreign_keys = 1")},
	} {
		t.Run(name, func(t *testing.T) {
			s, rc := newRecordStream(t, StreamOptions{})
			mustOK(t, s.Handle(context.Background(), req))
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if rc.discarded != 1 || rc.closed != 0 {
				t.Fatalf("discarded = %d, closed = %d; want 1, 0", rc.discarded, rc.closed)
			}
		})
	}
}

func TestReadOnlyStreamResetsQueryOnly(t *testing.T) {
	s, rc := newRecordStream(t, StreamOptions{ReadOnly: true})
	mustOK(t, s.Handle(context.Background(), execReq("SELECT 1")))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if rc.closed != 1 || rc.discarded != 0 {
		t.Fatalf("closed = %d, discarded = %d; want 1, 0", rc.closed, rc.discarded)
	}
	if v := innerInt(t, rc.Conn, "PRAGMA query_only"); v != "0" {
		t.Fatalf("query_only = %s, want 0", v)
	}
}

func TestPlainStreamReturned(t *testing.T) {
	s, rc := newRecordStream(t, StreamOptions{})
	mustOK(t, s.Handle(context.Background(), execReq("SELECT 1")))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if rc.closed != 1 || rc.discarded != 0 {
		t.Fatalf("closed = %d, discarded = %d; want 1, 0", rc.closed, rc.discarded)
	}
}

func TestStreamDiscardsAfterRejectedSequencePragma(t *testing.T) {
	// ExecuteSequence prepares each statement, which applies a flag pragma,
	// before the policy check rejects it.
	for name, tc := range map[string]struct {
		sql      string
		readOnly bool
	}{
		"foreign_keys read-only": {"PRAGMA foreign_keys = 1", true},
		"writable_schema":        {"PRAGMA writable_schema = 1", false},
		"query_only read-only":   {"PRAGMA query_only = 0", true},
	} {
		t.Run(name, func(t *testing.T) {
			s, rc := newRecordStream(t, StreamOptions{ReadOnly: tc.readOnly})
			wantErrCode(t, s.Handle(context.Background(), StreamRequest{Type: "sequence", SQL: sp(tc.sql)}), "BLOCKED")
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if rc.discarded != 1 || rc.closed != 0 {
				t.Fatalf("discarded = %d, closed = %d; want 1, 0", rc.discarded, rc.closed)
			}
		})
	}
}

func TestDiscardConn(t *testing.T) {
	rc := &recordConn{}
	if err := discardConn(rc); err != nil {
		t.Fatal(err)
	}
	if rc.discarded != 1 || rc.closed != 0 {
		t.Fatalf("discarded = %d, closed = %d; want 1, 0", rc.discarded, rc.closed)
	}
}

func TestReadOnlySequenceCannotClearQueryOnly(t *testing.T) {
	s := newTestStream(t, StreamOptions{ReadOnly: true})
	r := s.Handle(context.Background(), StreamRequest{Type: "sequence", SQL: sp("PRAGMA query_only = 0; CREATE TABLE x(a)")})
	if r.Type != "error" {
		t.Fatalf("want error, got %+v", r)
	}
	if n := innerInt(t, s.conn, "SELECT count(*) FROM sqlite_schema WHERE name='x'"); n != "0" {
		t.Fatalf("table x count = %s, want 0", n)
	}
	if v := innerInt(t, s.conn, "PRAGMA query_only"); v != "1" {
		t.Fatalf("query_only = %s, want 1", v)
	}
}

func TestSequenceCannotSetWritableSchema(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	wantErrCode(t, s.Handle(context.Background(), StreamRequest{Type: "sequence", SQL: sp("PRAGMA writable_schema = 1")}), "BLOCKED")
	if v := innerInt(t, s.conn, "PRAGMA writable_schema"); v != "0" {
		t.Fatalf("writable_schema = %s, want 0", v)
	}
}

// newSharedStreams opens a read-only and a read-write stream on one database
// with table t.
func newSharedStreams(t *testing.T, ro, rw StreamOptions) (*Stream, *Stream) {
	t.Helper()
	db, err := enginetest.Engine(t).Open(filepath.Join(t.TempDir(), "data.db"), engine.OpenOptions{BusyTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	open := func(o StreamOptions) *Stream {
		conn, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewStream(conn, o)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	w := open(rw)
	mustOK(t, w.Handle(context.Background(), execReq("CREATE TABLE t(x)")))
	return open(ro), w
}

func wantFastInsert(t *testing.T, w *Stream) {
	t.Helper()
	start := time.Now()
	mustOK(t, w.Handle(context.Background(), execReq("INSERT INTO t VALUES (2)")))
	if d := time.Since(start); d >= 500*time.Millisecond {
		t.Fatalf("insert took %v", d)
	}
}

func TestReadOnlyFailedWriteDoesNotBlockWriters(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	ctx := context.Background()
	mustOK(t, r.Handle(ctx, execReq("BEGIN")))
	res := r.Handle(ctx, execReq("INSERT INTO t VALUES (1)"))
	wantErrCode(t, res, "SQLITE_READONLY")
	if res.Error.Message != "attempt to write a readonly database" {
		t.Fatalf("message = %q", res.Error.Message)
	}
	if r.conn.IsAutocommit() {
		t.Fatal("read-only transaction ended")
	}
	wantFastInsert(t, w)
}

func TestReadOnlyBeginImmediateRefused(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	ctx := context.Background()
	wantErrCode(t, r.Handle(ctx, execReq("BEGIN IMMEDIATE")), "BLOCKED")
	wantErrCode(t, r.Handle(ctx, execReq("BEGIN EXCLUSIVE")), "BLOCKED")
	wantFastInsert(t, w)
}

func TestReadOnlyTransactionStillWorks(t *testing.T) {
	r, _ := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	ctx := context.Background()
	mustOK(t, r.Handle(ctx, execReq("BEGIN")))
	if count(t, r, "SELECT count(*) FROM t") != "0" {
		t.Fatal("unexpected rows")
	}
	mustOK(t, r.Handle(ctx, execReq("COMMIT")))

	br := mustOK(t, r.Handle(ctx, batchReq(step("BEGIN", nil), step("SELECT count(*) FROM t", okC(0)), step("COMMIT", okC(1))))).Result.(BatchResult)
	for i := range br.StepResults {
		if br.StepErrors[i] != nil || br.StepResults[i] == nil {
			t.Fatalf("step %d: %+v", i, br.StepErrors[i])
		}
	}

	mustOK(t, r.Handle(ctx, StreamRequest{Type: "sequence", SQL: sp("BEGIN; SELECT count(*) FROM t; COMMIT")}))
	if !r.conn.IsAutocommit() {
		t.Fatal("transaction left open")
	}
}

func TestReadOnlySequenceWriteIsReadonly(t *testing.T) {
	r, _ := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	wantErrCode(t, r.Handle(context.Background(), StreamRequest{Type: "sequence", SQL: sp("SELECT 1; INSERT INTO t VALUES (1)")}), "SQLITE_READONLY")
}

func journalMode(t *testing.T, s *Stream, sql string) string {
	t.Helper()
	r := mustOK(t, s.Handle(context.Background(), execReq(sql))).Result.(*StmtResult)
	return r.Rows[0][0].Text
}

// The read form of journal_mode works on a read-only stream, inside a
// transaction too, without taking the write gate.
func TestReadOnlyJournalModeRead(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	ctx := context.Background()
	for _, sql := range []string{"PRAGMA journal_mode", "PRAGMA main.journal_mode", "pragma /* c */ journal_mode;"} {
		if got := journalMode(t, r, sql); got != "wal" {
			t.Fatalf("%s = %q, want wal", sql, got)
		}
	}
	mustOK(t, r.Handle(ctx, execReq("BEGIN")))
	if got := journalMode(t, r, "PRAGMA journal_mode"); got != "wal" {
		t.Fatalf("in a transaction: %q", got)
	}
	wantFastInsert(t, w)
	mustOK(t, r.Handle(ctx, execReq("COMMIT")))
	wantErrCode(t, r.Handle(ctx, execReq("PRAGMA journal_mode = delete")), "BLOCKED")
}

// A read-only stream refuses a write before it waits for the write gate, so a
// writer holding the gate does not delay the error.
func TestReadOnlyWriteDoesNotWaitForWriter(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	ctx := context.Background()
	mustOK(t, w.Handle(ctx, execReq("BEGIN IMMEDIATE")))
	for _, req := range []StreamRequest{
		execReq("INSERT INTO t VALUES (1)"),
		{Type: "sequence", SQL: sp("SELECT 1; INSERT INTO t VALUES (1)")},
	} {
		start := time.Now()
		wantErrCode(t, r.Handle(ctx, req), "SQLITE_READONLY")
		if d := time.Since(start); d >= 500*time.Millisecond {
			t.Fatalf("%s: error after %v", req.Type, d)
		}
	}
}

const hugeErrorSQL = "SELECT json_extract('{}', printf('%.*c', 3000000, 'x'))"

func wantTruncated(t *testing.T, e *Error) {
	t.Helper()
	const marker = "…(truncated)"
	if e == nil {
		t.Fatal("want error")
	}
	if len(e.Message) > 4096+len(marker) || !strings.HasSuffix(e.Message, marker) {
		t.Fatalf("message length %d (code %s)", len(e.Message), e.Code)
	}
}

func TestHugeErrorMessageBounded(t *testing.T) {
	s := newTestStream(t, StreamOptions{ReadOnly: true, MaxResponseBytes: 1 << 20})
	r := s.Handle(context.Background(), execReq(hugeErrorSQL))
	if r.Type != "error" {
		t.Fatalf("want error, got %+v", r)
	}
	wantTruncated(t, r.Error)
}

func TestTriggerRaiseMessageBounded(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1 << 20})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	mustOK(t, s.Handle(ctx, execReq("CREATE TRIGGER tr BEFORE INSERT ON t BEGIN SELECT RAISE(ABORT, printf('%.*c', 5000000, 'x')); END")))
	r := s.Handle(ctx, execReq("INSERT INTO t VALUES(1)"))
	if r.Type != "error" {
		t.Fatalf("want error, got %+v", r)
	}
	wantTruncated(t, r.Error)
}

func TestCommitAfterOverflowReportsOK(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true, MaxResponseBytes: 1 << 20}, StreamOptions{MaxResponseBytes: 1 << 20})
	ctx := context.Background()
	w.ResetBudget()
	mustOK(t, w.Handle(ctx, execReq("BEGIN")))
	wantErrCode(t, w.Handle(ctx, execReq("SELECT randomblob(2000000)")), "RESPONSE_TOO_LARGE")
	mustOK(t, w.Handle(ctx, execReq("INSERT INTO t VALUES (7)")))
	mustOK(t, w.Handle(ctx, execReq("COMMIT")))
	if count(t, r, "SELECT count(*) FROM t WHERE x = 7") != "1" {
		t.Fatal("inserted row not visible")
	}
}

func TestRollbackAfterOverflowReportsOK(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true, MaxResponseBytes: 1 << 20}, StreamOptions{MaxResponseBytes: 1 << 20})
	ctx := context.Background()
	w.ResetBudget()
	mustOK(t, w.Handle(ctx, execReq("BEGIN")))
	wantErrCode(t, w.Handle(ctx, execReq("SELECT randomblob(2000000)")), "RESPONSE_TOO_LARGE")
	mustOK(t, w.Handle(ctx, execReq("INSERT INTO t VALUES (7)")))
	mustOK(t, w.Handle(ctx, execReq("ROLLBACK")))
	if count(t, r, "SELECT count(*) FROM t WHERE x = 7") != "0" {
		t.Fatal("rolled-back row visible")
	}
}

func TestColumnOverflowMessage(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxResponseBytes: 1 << 20})
	r := s.Handle(context.Background(), execReq(aliasSQL(2<<20)))
	wantErrCode(t, r, "RESPONSE_TOO_LARGE")
	if strings.Contains(r.Error.Message, "cursor") || !strings.HasPrefix(r.Error.Message, "response exceeds 1048576 bytes") {
		t.Fatalf("message: %q", r.Error.Message)
	}
}

// aliasSQL selects no rows under a column name of n bytes.
func aliasSQL(n int) string {
	return `SELECT 1 AS "` + strings.Repeat("a", n) + `" WHERE 0`
}

func TestCursorColumnBudget(t *testing.T) {
	const budget = 4 << 20
	s := newTestStream(t, StreamOptions{MaxResponseBytes: budget})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "store_sql", SQLID: new(int32(1)), SQL: sp(aliasSQL(1 << 20))}))
	var steps []BatchStep
	for range 20 {
		steps = append(steps, BatchStep{Stmt: Stmt{SQLID: new(int32(1))}})
	}
	s.ResetBudget()
	colBytes, begins, tooLarge := 0, 0, 0
	err := s.Cursor(ctx, Batch{Steps: steps}, func(e CursorEntry) error {
		switch e.Type {
		case "step_begin":
			begins++
			for _, c := range e.Cols {
				colBytes += len(c.Name)
				if c.Decltype != nil {
					colBytes += len(*c.Decltype)
				}
			}
		case "step_error":
			if e.Error.Code != "RESPONSE_TOO_LARGE" {
				t.Fatalf("step error %+v", e.Error)
			}
			tooLarge++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if colBytes > budget {
		t.Fatalf("step_begin column bytes %d > %d", colBytes, budget)
	}
	if begins == 0 || tooLarge == 0 || begins+tooLarge != 20 {
		t.Fatalf("begins %d, too large %d", begins, tooLarge)
	}
}

func storeSQL(s *Stream, id int32, sql string) StreamResult {
	return s.Handle(context.Background(), StreamRequest{Type: "store_sql", SQL: &sql, SQLID: &id})
}

func closeSQL(t *testing.T, s *Stream, id int32) {
	t.Helper()
	mustOK(t, s.Handle(context.Background(), StreamRequest{Type: "close_sql", SQLID: &id}))
}

func TestStoredSQLCountCap(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxStoredSQL: 1000})
	for i := int32(0); i < 1000; i++ {
		mustOK(t, storeSQL(s, i, "SELECT 1"))
	}
	wantErrCode(t, storeSQL(s, 1000, "SELECT 1"), "PROTOCOL_ERROR")
	closeSQL(t, s, 0)
	mustOK(t, storeSQL(s, 1000, "SELECT 1"))
}

func TestStoredSQLByteCap(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxStoredSQLBytes: 4 << 20})
	mib := strings.Repeat("x", 1<<20)
	for i := int32(0); i < 4; i++ {
		mustOK(t, storeSQL(s, i, mib))
	}
	wantErrCode(t, storeSQL(s, 4, "x"), "PROTOCOL_ERROR")
	closeSQL(t, s, 0)
	mustOK(t, storeSQL(s, 4, mib))
	wantErrCode(t, storeSQL(s, 5, "x"), "PROTOCOL_ERROR")
}

func TestStoredSQLDuplicateKeepsTotal(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxStoredSQLBytes: 10})
	mustOK(t, storeSQL(s, 1, "12345"))
	wantErrCode(t, storeSQL(s, 1, "1234567"), "SQL_INPUT_ERROR")
	mustOK(t, storeSQL(s, 2, "12345"))
}

func TestCloseUnknownSQLID(t *testing.T) {
	s := newTestStream(t, StreamOptions{MaxStoredSQL: 10})
	closeSQL(t, s, 99)
	for i := int32(0); i < 10; i++ {
		mustOK(t, storeSQL(s, i, "SELECT 1"))
	}
	wantErrCode(t, storeSQL(s, 10, "SELECT 1"), "PROTOCOL_ERROR")
}

// endlessSQL runs until it is interrupted, so tests that need a timeout to
// fire do not depend on how fast the machine runs SQL.
const endlessSQL = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT count(*) FROM c"

const requestTimeoutMsg = "request timed out after 500ms"

func isRequestTimeoutMsg(e *Error) bool {
	return e != nil && e.Code == "SQLITE_INTERRUPT" && e.Message == requestTimeoutMsg
}

func TestRequestTimeoutStopsBatch(t *testing.T) {
	// The statement timeout is longer than the request timeout, so the
	// endless step can only be stopped by the request deadline.
	s := newTestStream(t, StreamOptions{StatementTimeout: time.Second, RequestTimeout: 500 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	const quick = 3
	steps := make([]BatchStep, 0, quick+4)
	for range quick {
		steps = append(steps, step("SELECT 1", nil))
	}
	for range 4 {
		steps = append(steps, step(endlessSQL, nil))
	}
	start := time.Now()
	br := mustOK(t, s.Handle(ctx, batchReq(steps...))).Result.(BatchResult)
	if d := time.Since(start); d >= 800*time.Millisecond {
		t.Errorf("took %s, want about 500ms", d)
	}
	for i := range quick {
		if br.StepResults[i] == nil || br.StepErrors[i] != nil {
			t.Errorf("step %d: want a result, got %+v", i, br.StepErrors[i])
		}
	}
	for i := quick; i < len(steps); i++ {
		if br.StepResults[i] != nil || !isRequestTimeoutMsg(br.StepErrors[i]) {
			t.Errorf("step %d: want request timeout, got %+v", i, br.StepErrors[i])
		}
	}
	if got := count(t, s, "SELECT 1"); got != "1" {
		t.Errorf("next statement = %s", got)
	}
}

func TestStatementTimeoutInsideRequest(t *testing.T) {
	// The statement-timeout error itself shows the statement deadline fired
	// first; the request deadline only bounds the wait under load.
	const reqTimeout = 5 * time.Second
	s := newTestStream(t, StreamOptions{StatementTimeout: 200 * time.Millisecond, RequestTimeout: reqTimeout})
	ctx, cancel := context.WithTimeout(context.Background(), reqTimeout)
	defer cancel()
	start := time.Now()
	br := mustOK(t, s.Handle(ctx, batchReq(step(endlessSQL, nil)))).Result.(BatchResult)
	if d := time.Since(start); d >= reqTimeout {
		t.Errorf("took %s, want about 200ms", d)
	}
	wantTimeout(t, br.StepErrors[0])
}

func TestRequestTimeoutStopsLaterRequests(t *testing.T) {
	s := newTestStream(t, StreamOptions{RequestTimeout: 500 * time.Millisecond})
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	sql := "SELECT 1"
	id := int32(1)
	for _, req := range []StreamRequest{
		execReq("SELECT 1"),
		{Type: "sequence", SQL: &sql},
		{Type: "describe", SQL: &sql},
	} {
		r := s.Handle(ctx, req)
		if r.Type != "error" || !isRequestTimeoutMsg(r.Error) {
			t.Errorf("%s: want request timeout, got %+v", req.Type, r.Error)
		}
	}
	br := mustOK(t, s.Handle(ctx, batchReq(step("SELECT 1", nil)))).Result.(BatchResult)
	if !isRequestTimeoutMsg(br.StepErrors[0]) {
		t.Errorf("batch step: want request timeout, got %+v", br.StepErrors[0])
	}
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "store_sql", SQL: &sql, SQLID: &id}))
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "close_sql", SQLID: &id}))
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "get_autocommit"}))
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "close"}))

	var entries []CursorEntry
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step("SELECT 1", nil), step("SELECT 2", nil)}}, func(e CursorEntry) error {
		entries = append(entries, e)
		return nil
	})
	if err == nil {
		t.Error("cursor: want an error so no replication_index follows")
	}
	if len(entries) != 1 || entries[0].Type != "step_error" || !isRequestTimeoutMsg(entries[0].Error) {
		t.Errorf("cursor entries: %+v", entries)
	}
}

func TestClientCancelIsNotRequestTimeout(t *testing.T) {
	s := newTestStream(t, StreamOptions{RequestTimeout: 500 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := s.Handle(ctx, execReq("SELECT 1"))
	if r.Type != "error" || r.Error == nil {
		t.Fatalf("want error, got %+v", r)
	}
	if strings.HasPrefix(r.Error.Message, "request timed out") {
		t.Errorf("client cancel reported as request timeout: %+v", r.Error)
	}
}

func TestRequestTimeoutAllowsRollback(t *testing.T) {
	s := newTestStream(t, StreamOptions{StatementTimeout: 200 * time.Millisecond, RequestTimeout: 500 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	// Each endless step ends at the 200 ms statement timeout until the 500 ms
	// request deadline passes; the steps after it get the request timeout.
	steps := []BatchStep{step("BEGIN", nil)}
	for range 5 {
		steps = append(steps, step(endlessSQL, nil))
	}
	n := uint32(len(steps))
	steps = append(steps,
		step("COMMIT", okC(n-1)),
		step("ROLLBACK", &BatchCond{Type: "not", Cond: okC(n)}),
	)
	br := mustOK(t, s.Handle(ctx, batchReq(steps...))).Result.(BatchResult)
	if !isRequestTimeoutMsg(br.StepErrors[n-1]) {
		t.Fatalf("last slow step: want request timeout, got %+v", br.StepErrors[n-1])
	}
	if br.StepResults[n] != nil || br.StepErrors[n] != nil {
		t.Errorf("COMMIT should be skipped: %+v %+v", br.StepResults[n], br.StepErrors[n])
	}
	if br.StepResults[n+1] == nil {
		t.Fatalf("ROLLBACK did not run: %+v", br.StepErrors[n+1])
	}
	if s.InTransaction() {
		t.Error("stream still in a transaction after ROLLBACK")
	}
}

func TestRequestTimeoutBlocksCommitAndSavepointRollback(t *testing.T) {
	s := newTestStream(t, StreamOptions{RequestTimeout: 500 * time.Millisecond})
	mustOK(t, s.Handle(context.Background(), execReq("BEGIN")))
	mustOK(t, s.Handle(context.Background(), execReq("SAVEPOINT sp")))
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	for _, sql := range []string{"COMMIT", "END", "ROLLBACK TO sp"} {
		r := s.Handle(ctx, execReq(sql))
		if r.Type != "error" || !isRequestTimeoutMsg(r.Error) {
			t.Errorf("%s: want request timeout, got %+v", sql, r)
		}
	}
	mustOK(t, s.Handle(ctx, execReq("rollback transaction")))
	if s.InTransaction() {
		t.Error("still in a transaction")
	}

	mustOK(t, s.Handle(context.Background(), execReq("BEGIN")))
	var entries []CursorEntry
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step("ROLLBACK", nil)}}, func(e CursorEntry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil || s.InTransaction() {
		t.Errorf("cursor ROLLBACK: err=%v inTxn=%v entries=%+v", err, s.InTransaction(), entries)
	}
}

// countingEngine counts the connections its databases open.
type countingEngine struct {
	engine.Engine
	n *int
}

func (e countingEngine) Open(path string, o engine.OpenOptions) (engine.DB, error) {
	db, err := e.Engine.Open(path, o)
	if err != nil {
		return nil, err
	}
	return countingDB{DB: db, n: e.n}, nil
}

type countingDB struct {
	engine.DB
	n *int
}

func (d countingDB) Connect() (engine.Conn, error) {
	*d.n++
	return d.DB.Connect()
}

// A pooled connection carries the access mode of the stream that used it
// last unless every stream sets its own.
func TestPooledConnAccessFollowsStream(t *testing.T) {
	var connects int
	m := dbmanager.New(countingEngine{Engine: enginetest.Engine(t), n: &connects}, t.TempDir(), dbmanager.Options{})
	t.Cleanup(func() { m.Close() })
	hd, err := m.Acquire(context.Background(), "db1", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(hd.Release)
	open := func(readOnly bool) (*Stream, engine.Conn) {
		t.Helper()
		c, err := hd.Connect()
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewStream(c, StreamOptions{ReadOnly: readOnly})
		if err != nil {
			t.Fatal(err)
		}
		return s, c
	}
	const set = "PRAGMA user_version = 3"

	rw, _ := open(false)
	if err := rw.Close(); err != nil {
		t.Fatal(err)
	}
	ro, c := open(true)
	_, err = c.Execute(context.Background(), engine.Stmt{SQL: set}, discardSink{})
	var ee *engine.Error
	if !errors.As(err, &ee) || ee.Code != "BLOCKED" {
		t.Fatalf("%s on a reused read-only stream conn: err = %v, want BLOCKED", set, err)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}
	rw, c = open(false)
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: set}, discardSink{}); err != nil {
		t.Fatalf("%s on a reused read-write stream conn: %v", set, err)
	}
	if err := rw.Close(); err != nil {
		t.Fatal(err)
	}
	if connects != 1 {
		t.Fatalf("engine connections opened = %d, want 1 (every stream reuses the pooled conn)", connects)
	}
}

// wantFTS5Blocked checks that sql is refused as an FTS5 command on
// every path that runs the policy.
func wantFTS5Blocked(t *testing.T, s *Stream, sql string) {
	t.Helper()
	ctx := context.Background()
	wantMsg := func(where string, e *Error) {
		t.Helper()
		if e == nil || e.Code != "BLOCKED" || e.Message != "FTS5 commands are not allowed" {
			t.Fatalf("%s %q: %+v", where, sql, e)
		}
	}
	wantMsg("execute", s.Handle(ctx, execReq(sql)).Error)
	wantMsg("describe", s.Handle(ctx, StreamRequest{Type: "describe", SQL: &sql}).Error)
	seq := "SELECT 1; " + sql
	wantMsg("sequence", s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}).Error)
	br := mustOK(t, s.Handle(ctx, batchReq(step(sql, nil)))).Result.(BatchResult)
	wantMsg("batch", br.StepErrors[0])
	var entries []CursorEntry
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step(sql, nil)}}, func(e CursorEntry) error {
		entries = append(entries, e)
		return nil
	})
	if err != nil || len(entries) != 1 || entries[0].Type != "step_error" {
		t.Fatalf("cursor %q: %v %+v", sql, err, entries)
	}
	wantMsg("cursor", entries[0].Error)
}

func TestFTS5Works(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE VIRTUAL TABLE ft USING fts5(a, b)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO ft(a, b) VALUES('x', 'y')")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO ft VALUES('z', 'w')")))
	r := mustOK(t, s.Handle(ctx, execReq("SELECT a FROM ft WHERE ft MATCH 'x'"))).Result.(*StmtResult)
	if len(r.Rows) != 1 || r.Rows[0][0].Text != "x" {
		t.Fatalf("MATCH rows = %+v", r.Rows)
	}
	for _, sql := range []string{
		"INSERT INTO ft(ft) VALUES('optimize')",
		"INSERT INTO ft(ft) VALUES('rebuild')",
		"INSERT INTO ft(ft, rank) VALUES('rank', 'bm25(10.0)')",
		"INSERT INTO ft(a, ft) VALUES('x', 'optimize')",
		`INSERT INTO "FT"("ft") VALUES('merge')`,
		"INSERT INTO main.ft(ft) VALUES('merge')",
		"REPLACE INTO ft(ft) VALUES('rebuild')",
		"WITH c AS (SELECT 1) INSERT INTO ft(ft) SELECT 'rebuild' FROM c",
		"CREATE TRIGGER tr AFTER INSERT ON ft BEGIN INSERT INTO ft(ft) VALUES('rebuild'); END",
	} {
		wantFTS5Blocked(t, s, sql)
	}

	// Inside a transaction the lookup runs on the stream's connection and
	// leaves the transaction open.
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO ft(a) VALUES('t')")))
	wantFTS5Blocked(t, s, "INSERT INTO ft(ft) VALUES('optimize')")
	if s.conn.IsAutocommit() {
		t.Fatal("transaction ended")
	}
	mustOK(t, s.Handle(ctx, execReq("COMMIT")))
	if got := count(t, s, "SELECT count(*) FROM ft"); got != "3" {
		t.Fatalf("rows = %s, want 3", got)
	}

	// The check callback sees a table created earlier in the same sequence.
	seq := "CREATE VIRTUAL TABLE f2 USING fts5(a); INSERT INTO f2(f2) VALUES('rebuild')"
	wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}), "BLOCKED")
	if got := count(t, s, "SELECT count(*) FROM sqlite_schema WHERE name = 'f2'"); got != "1" {
		t.Fatal("first statement should have run")
	}
}

func TestFTS5CandidateLookup(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE tag(tag)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO tag(tag) VALUES('x')")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO TAG(Tag) VALUES('y')")))
	seq := "CREATE TABLE t2(t2); INSERT INTO t2(t2) VALUES('x')"
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}))
	if got := count(t, s, "SELECT count(*) FROM t2"); got != "1" {
		t.Fatalf("t2 rows = %s", got)
	}
	wantFTS5Blocked(t, s, "CREATE TRIGGER tr AFTER INSERT ON tag BEGIN INSERT INTO nosuch(nosuch) VALUES('rebuild'); END")
	wantFTS5Blocked(t, s, "INSERT INTO nosuch(nosuch) VALUES('rebuild')")
	if got := count(t, s, "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger'"); got != "0" {
		t.Fatal("trigger created")
	}
}

func TestFTS5LookupReadOnly(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{ReadOnly: true}, StreamOptions{})
	ctx := context.Background()
	mustOK(t, w.Handle(ctx, execReq("CREATE VIRTUAL TABLE ft USING fts5(a)")))
	mustOK(t, w.Handle(ctx, execReq("CREATE TABLE tag(tag)")))
	wantFTS5Blocked(t, r, "INSERT INTO ft(ft) VALUES('optimize')")
	wantErrCode(t, r.Handle(ctx, execReq("INSERT INTO tag(tag) VALUES('x')")), "SQLITE_READONLY")
	mustOK(t, r.Handle(ctx, execReq("BEGIN")))
	wantFTS5Blocked(t, r, "INSERT INTO ft(ft) VALUES('optimize')")
	mustOK(t, r.Handle(ctx, execReq("COMMIT")))
}

// A candidate that passes the lookup is charged the same rows as the same
// insert without a column list, and the write gate is released after it.
func TestFTS5LookupNotCharged(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStreamOn(t, m, capi.ProfileSQLite)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE tag(tag)")))
	r0, w0 := m.counts()
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO tag VALUES('x')")))
	r1, w1 := m.counts()
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO tag(tag) VALUES('x')")))
	r2, w2 := m.counts()
	if r2-r1 != r1-r0 || w2-w1 != w1-w0 {
		t.Fatalf("candidate insert charged read %d written %d, plain insert read %d written %d", r2-r1, w2-w1, r1-r0, w1-w0)
	}
	wantFTS5Blocked(t, s, "INSERT INTO nosuch(nosuch) VALUES('rebuild')")
	if r3, w3 := m.counts(); r3 != r2 || w3 != w2 {
		t.Fatalf("refused statements charged read %d written %d", r3-r2, w3-w2)
	}
}

func TestFTS5LookupReleasesWriteGate(t *testing.T) {
	r, w := newSharedStreams(t, StreamOptions{}, StreamOptions{})
	ctx := context.Background()
	mustOK(t, r.Handle(ctx, execReq("CREATE TABLE tag(tag)")))
	mustOK(t, r.Handle(ctx, execReq("INSERT INTO tag(tag) VALUES('x')")))
	wantFastInsert(t, w)
	mustOK(t, r.Handle(ctx, execReq("BEGIN")))
	mustOK(t, r.Handle(ctx, execReq("INSERT INTO tag(tag) VALUES('y')")))
	mustOK(t, r.Handle(ctx, execReq("ROLLBACK")))
	wantFastInsert(t, w)
}

func TestFTS5LookupTurso(t *testing.T) {
	s := newCapiStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE tag(tag)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO tag(tag) VALUES('x')")))
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO TAG(tag) VALUES('y')")))
	mustOK(t, s.Handle(ctx, execReq("COMMIT")))
	seq := "CREATE TABLE t2(t2); INSERT INTO t2(t2) VALUES('x')"
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}))
	wantFTS5Blocked(t, s, "INSERT INTO nosuch(nosuch) VALUES('rebuild')")
}

// SQLite keeps a trigger when its target table is dropped and resolves the
// body by name when it fires, so a trigger stored while ft was a regular
// table must not reach an FTS5 table created or renamed to ft later.
func TestFTS5TriggerRetarget(t *testing.T) {
	ctx := context.Background()
	setup := []string{
		"CREATE TABLE base(a)",
		"CREATE TABLE ft(ft)",
		"CREATE TRIGGER tr AFTER INSERT ON base BEGIN INSERT INTO ft(ft) VALUES('optimize'); END",
		"DROP TABLE ft",
	}
	t.Run("create", func(t *testing.T) {
		s := newTestStream(t, StreamOptions{})
		for _, sql := range setup {
			mustOK(t, s.Handle(ctx, execReq(sql)))
		}
		wantFTS5Blocked(t, s, "CREATE VIRTUAL TABLE ft USING fts5(a)")
		wantFTS5Blocked(t, s, `CREATE VIRTUAL TABLE IF NOT EXISTS main."FT" USING fts5(a)`)
		seq := "CREATE TABLE other(a); CREATE VIRTUAL TABLE ft USING fts5(a)"
		wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}), "BLOCKED")
		if got := count(t, s, "SELECT count(*) FROM sqlite_schema WHERE name = 'ft'"); got != "0" {
			t.Fatal("ft created")
		}
		mustOK(t, s.Handle(ctx, execReq("CREATE VIRTUAL TABLE other_ft USING fts5(a)")))
		mustOK(t, s.Handle(ctx, execReq("DROP TRIGGER tr")))
		mustOK(t, s.Handle(ctx, execReq("CREATE VIRTUAL TABLE ft USING fts5(a)")))
	})
	t.Run("rename", func(t *testing.T) {
		s := newTestStream(t, StreamOptions{})
		for _, sql := range setup {
			mustOK(t, s.Handle(ctx, execReq(sql)))
		}
		mustOK(t, s.Handle(ctx, execReq("CREATE VIRTUAL TABLE x USING fts5(a)")))
		wantFTS5Blocked(t, s, "ALTER TABLE x RENAME TO ft")
		seq := "SELECT 1; ALTER TABLE x RENAME TO [Ft]"
		wantErrCode(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &seq}), "BLOCKED")
		mustOK(t, s.Handle(ctx, execReq("DROP TRIGGER tr")))
		mustOK(t, s.Handle(ctx, execReq("ALTER TABLE x RENAME TO ft")))
	})
}

func TestFTS5CandidateView(t *testing.T) {
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE log(a)")))
	mustOK(t, s.Handle(ctx, execReq("CREATE VIEW v AS SELECT a AS v FROM log")))
	mustOK(t, s.Handle(ctx, execReq("CREATE TRIGGER tr INSTEAD OF INSERT ON v BEGIN INSERT INTO log VALUES(NEW.v); END")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO v(v) VALUES('x')")))
	if got := count(t, s, "SELECT count(*) FROM log"); got != "1" {
		t.Fatalf("log rows = %s", got)
	}
}

// lagStream returns a stream whose backups lag by *lag, with refusals counted
// in *refused.
func lagStream(t *testing.T, lag *time.Duration, refused *int, o StreamOptions) *Stream {
	t.Helper()
	o.BackupLag = func() time.Duration { return *lag }
	o.MaxUnsynced = 2 * time.Second
	o.OnBackupRefused = func() { *refused++ }
	return newTestStream(t, o)
}

func TestWritesRefusedWhileBackupLags(t *testing.T) {
	var lag time.Duration
	var refused int
	s := lagStream(t, &lag, &refused, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	lag = 3 * time.Second
	r := s.Handle(ctx, execReq("INSERT INTO t VALUES(1)"))
	wantErrCode(t, r, ErrCodeBackupUnavailable.Code)
	if r.Error.Message != ErrCodeBackupUnavailable.Message {
		t.Fatalf("message = %q", r.Error.Message)
	}
	wantErrCode(t, s.Handle(ctx, execReq("CREATE TABLE u(x)")), "BACKUP_UNAVAILABLE")
	mustOK(t, s.Handle(ctx, execReq("SELECT * FROM t")))

	res := mustOK(t, s.Handle(ctx, batchReq(step("INSERT INTO t VALUES (2)", nil), step("SELECT 1", nil)))).Result.(BatchResult)
	if res.StepErrors[0] == nil || res.StepErrors[0].Code != "BACKUP_UNAVAILABLE" || res.StepResults[1] == nil {
		t.Fatalf("batch: %+v", res)
	}
	var code string
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step("INSERT INTO t VALUES (3)", nil), step("SELECT 1", nil)}}, func(e CursorEntry) error {
		if e.Error != nil {
			code = e.Error.Code
		}
		return nil
	})
	if err != nil || code != "BACKUP_UNAVAILABLE" {
		t.Fatalf("cursor: err %v code %q", err, code)
	}
	wantErrCode(t, s.Handle(ctx, seqReq("SELECT 1; INSERT INTO t VALUES (4)")), "BACKUP_UNAVAILABLE")
	mustOK(t, s.Handle(ctx, seqReq("SELECT 1; SELECT 2")))
	if got := count(t, s, "SELECT count(*) FROM t"); got != "0" {
		t.Fatalf("rows = %s, want 0", got)
	}
	if refused != 5 {
		t.Fatalf("refused = %d, want 5", refused)
	}

	lag = 2*time.Second - time.Millisecond
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES(1)")))
}

func TestCommitRefusedWhileBackupLags(t *testing.T) {
	ctx := context.Background()
	for _, end := range []string{"COMMIT", "END", "end transaction"} {
		for _, mode := range []string{"execute", "sequence"} {
			t.Run(end+"/"+mode, func(t *testing.T) {
				var lag time.Duration
				var refused int
				s := lagStream(t, &lag, &refused, StreamOptions{})
				mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
				mustOK(t, s.Handle(ctx, execReq("BEGIN")))
				mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES(1)")))
				lag = 3 * time.Second
				req := execReq(end)
				if mode == "sequence" {
					req = seqReq("SELECT 1; " + end + "; SELECT 2")
				}
				wantErrCode(t, s.Handle(ctx, req), "BACKUP_UNAVAILABLE")
				if s.InTransaction() {
					t.Fatal("transaction still open")
				}
				if refused != 1 {
					t.Fatalf("refused = %d, want 1", refused)
				}
				lag = 0
				if got := count(t, s, "SELECT count(*) FROM t"); got != "0" {
					t.Fatalf("rows = %s, want 0", got)
				}
			})
		}
	}
}

func TestRollbackAndReadsPassWhileBackupLags(t *testing.T) {
	var lag time.Duration
	var refused int
	s := lagStream(t, &lag, &refused, StreamOptions{})
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES(1)")))
	lag = 3 * time.Second
	mustOK(t, s.Handle(ctx, execReq("SELECT * FROM t")))
	mustOK(t, s.Handle(ctx, execReq("ROLLBACK")))
	if s.InTransaction() || refused != 0 {
		t.Fatalf("in transaction %v, refused %d", s.InTransaction(), refused)
	}
	// COMMIT in autocommit is a no-op error from the engine, not a refusal.
	r := s.Handle(ctx, execReq("COMMIT"))
	if r.Type == "error" && r.Error.Code == "BACKUP_UNAVAILABLE" {
		t.Fatalf("COMMIT in autocommit refused: %+v", r.Error)
	}
}

func TestBackupLagReasons(t *testing.T) {
	ctx := context.Background()
	lag := 3 * time.Second
	t.Run("readonly", func(t *testing.T) {
		var refused int
		s := lagStream(t, &lag, &refused, StreamOptions{ReadOnly: true})
		wantErrCode(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")), "SQLITE_READONLY")
	})
	t.Run("quota and lag", func(t *testing.T) {
		var refused int
		m := &fakeMeter{}
		m.set(metering.Status{WriteBlocked: true})
		s := lagStream(t, &lag, &refused, StreamOptions{DBID: "db1", Meter: m})
		wantErrCode(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")), "BACKUP_UNAVAILABLE")
	})
	t.Run("quota only", func(t *testing.T) {
		var refused int
		var none time.Duration
		m := &fakeMeter{}
		m.set(metering.Status{WriteBlocked: true})
		s := lagStream(t, &none, &refused, StreamOptions{DBID: "db1", Meter: m})
		wantErrCode(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")), "QUOTA_EXCEEDED")
	})
	t.Run("backups off", func(t *testing.T) {
		s := newTestStream(t, StreamOptions{})
		mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	})
}

// RELEASE is refused without running and without rolling back: the
// transaction stays open and commits once backups catch up.
func TestReleaseRefusedWhileBackupLags(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"execute", "sequence"} {
		t.Run(mode, func(t *testing.T) {
			var lag time.Duration
			var refused int
			s := lagStream(t, &lag, &refused, StreamOptions{})
			mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
			mustOK(t, s.Handle(ctx, execReq("SAVEPOINT sp")))
			mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES(1)")))
			lag = 3 * time.Second
			req := execReq("RELEASE sp")
			if mode == "sequence" {
				req = seqReq("SELECT 1; RELEASE sp; SELECT 2")
			}
			wantErrCode(t, s.Handle(ctx, req), "BACKUP_UNAVAILABLE")
			if !s.InTransaction() || refused != 1 {
				t.Fatalf("in transaction %v, refused %d", s.InTransaction(), refused)
			}
			lag = 0
			mustOK(t, s.Handle(ctx, execReq("RELEASE sp")))
			if s.InTransaction() {
				t.Fatal("RELEASE did not commit")
			}
			if got := count(t, s, "SELECT count(*) FROM t"); got != "1" {
				t.Fatalf("rows = %s, want 1", got)
			}
		})
	}
}

// A read-only stream cannot have written, so its COMMIT is not gated.
func TestReadOnlyCommitPassesWhileBackupLags(t *testing.T) {
	ctx := context.Background()
	var lag time.Duration
	var refused int
	s := lagStream(t, &lag, &refused, StreamOptions{ReadOnly: true})
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	mustOK(t, s.Handle(ctx, execReq("SELECT 1")))
	lag = 3 * time.Second
	mustOK(t, s.Handle(ctx, execReq("COMMIT")))
	if s.InTransaction() || refused != 0 {
		t.Fatalf("in transaction %v, refused %d", s.InTransaction(), refused)
	}
}
