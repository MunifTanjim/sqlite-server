// Package enginetest is a conformance suite for engine.Engine implementations.
package enginetest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

type collector struct {
	cols []engine.Col
	rows [][]engine.Value
}

func (c *collector) Begin(cols []engine.Col) error { c.cols = cols; return nil }
func (c *collector) Row(row []engine.Value) error {
	c.rows = append(c.rows, append([]engine.Value(nil), row...))
	return nil
}

type peekSink struct {
	hdr  []engine.ValueHeader
	rows int
}

func (p *peekSink) Begin([]engine.Col) error { return nil }
func (p *peekSink) Row([]engine.Value) error { p.rows++; return nil }
func (p *peekSink) PeekRow(hdr []engine.ValueHeader) bool {
	p.hdr = append([]engine.ValueHeader(nil), hdr...)
	return false
}

func open(t *testing.T, e engine.Engine, opts engine.OpenOptions) (engine.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data.db")
	db, err := e.Open(path, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func connect(t *testing.T, db engine.DB) engine.Conn {
	t.Helper()
	c, err := db.Connect()
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func query(t *testing.T, c engine.Conn, sql string, args ...engine.Value) *collector {
	t.Helper()
	col := &collector{}
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, Args: args, WantRows: true}, col); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return col
}

func exec(t *testing.T, c engine.Conn, sql string) engine.ExecResult {
	t.Helper()
	res, err := c.Execute(context.Background(), engine.Stmt{SQL: sql}, &collector{})
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return res
}

func wantCode(t *testing.T, err error, code, ext string) {
	t.Helper()
	var ee *engine.Error
	if !errors.As(err, &ee) {
		t.Fatalf("error = %v (%T), want *engine.Error %s", err, err, code)
	}
	if ee.Code != code {
		t.Fatalf("code = %q (%s), want %q", ee.Code, ee.Message, code)
	}
	if ext != "" && ee.ExtendedCode != ext {
		t.Fatalf("extended code = %q (%s), want %q", ee.ExtendedCode, ee.Message, ext)
	}
}

func intv(i int64) engine.Value { return engine.Value{Kind: engine.KindInt, Int: i} }
func textv(s string) engine.Value {
	return engine.Value{Kind: engine.KindText, Text: s}
}

// Run executes the conformance suite against e.
func Run(t *testing.T, e engine.Engine) {
	t.Run("DurableDefaults", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		jm := query(t, c, "PRAGMA journal_mode")
		if len(jm.rows) != 1 || !strings.EqualFold(jm.rows[0][0].Text, "wal") {
			t.Errorf("journal_mode = %+v, want wal", jm.rows)
		}
		sy := query(t, c, "PRAGMA synchronous")
		wantSync := int64(1)
		if strings.Contains(t.Name(), "turso") {
			wantSync = 2
		}
		if len(sy.rows) != 1 || sy.rows[0][0].Int != wantSync {
			t.Errorf("synchronous = %+v, want %d", sy.rows, wantSync)
		}
	})

	t.Run("ManualCheckpoint", func(t *testing.T) {
		db, path := open(t, e, engine.OpenOptions{ManualCheckpoint: true})
		c := connect(t, db)
		ac := query(t, c, "PRAGMA wal_autocheckpoint")
		if len(ac.rows) != 1 || ac.rows[0][0].Int != 0 {
			// The turso profile ignores wal_autocheckpoint; backups are
			// disabled there, so only the sqlite profile must honour it.
			if strings.Contains(t.Name(), "turso") {
				t.Skipf("turso profile ignores wal_autocheckpoint (got %+v)", ac.rows)
			}
			t.Fatalf("wal_autocheckpoint = %+v, want 0", ac.rows)
		}
		jl := query(t, c, "PRAGMA journal_size_limit")
		if len(jl.rows) != 1 || jl.rows[0][0].Int != 64<<20 {
			t.Errorf("journal_size_limit = %+v, want %d", jl.rows, 64<<20)
		}
		ps := query(t, c, "PRAGMA page_size").rows[0][0].Int
		exec(t, c, "CREATE TABLE m(a)")
		for i := 0; i < 2000; i++ {
			exec(t, c, "INSERT INTO m VALUES (randomblob(100))")
		}
		fi, err := os.Stat(path + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		// 2000 separate commits write at least 2000 frames; an automatic
		// checkpoint would reset the WAL after about 1000.
		if fi.Size() <= 2000*ps {
			t.Errorf("wal size = %d, want > %d (no automatic checkpoint)", fi.Size(), 2000*ps)
		}
	})

	t.Run("ManualCheckpointKeepsWALOnReopen", func(t *testing.T) {
		// Backups are disabled on the turso profile, so only the sqlite
		// profile must keep the WAL.
		if strings.Contains(t.Name(), "turso") {
			t.Skip("turso profile does not support backups")
		}
		opts := engine.OpenOptions{ManualCheckpoint: true}
		db, path := open(t, e, opts)
		c, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		exec(t, c, "CREATE TABLE k(a)")
		for i := 0; i < 10; i++ {
			exec(t, c, "INSERT INTO k VALUES (1)")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}

		// Copying the files while db is open gives the image a crash leaves.
		crash := filepath.Join(t.TempDir(), "data.db")
		for _, sfx := range []string{"", "-wal", "-shm"} {
			b, err := os.ReadFile(path + sfx)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(crash+sfx, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		cdb, err := e.Open(crash, opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		fi, err := os.Stat(crash + "-wal")
		if err != nil {
			_ = cdb.Close()
			t.Fatalf("WAL after Open: %v", err)
		}
		if fi.Size() <= 32 {
			_ = cdb.Close()
			t.Fatalf("WAL after Open is %d bytes, want > 32", fi.Size())
		}
		if err := cdb.Close(); err != nil {
			t.Fatal(err)
		}
		if err := cdb.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}

		rdb, err := e.Open(crash, engine.OpenOptions{})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = rdb.Close() })
		if n := query(t, connect(t, rdb), "SELECT count(*) FROM k").rows[0][0].Int; n != 10 {
			t.Fatalf("rows after reopen = %d, want 10", n)
		}
	})

	t.Run("QueryOnlyWriteIsReadonly", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE q(a)")
		exec(t, c, "PRAGMA query_only = 1")
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO q VALUES (1)"}, &collector{})
		wantCode(t, err, "SQLITE_READONLY", "")
	})

	t.Run("PeekRowSkipsCopy", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		const n = 64 << 20
		sink := &peekSink{}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		_, err := c.Execute(context.Background(), engine.Stmt{
			SQL: "SELECT 7, randomblob(?), 'abc'", Args: []engine.Value{intv(n)}, WantRows: true,
		}, sink)
		runtime.ReadMemStats(&after)
		if err != nil {
			t.Fatal(err)
		}
		if sink.rows != 0 {
			t.Fatalf("Row called %d times after PeekRow returned false", sink.rows)
		}
		want := []engine.ValueHeader{{Kind: engine.KindInt}, {Kind: engine.KindBlob, Len: n}, {Kind: engine.KindText, Len: 3}}
		if len(sink.hdr) != len(want) {
			t.Fatalf("headers = %+v", sink.hdr)
		}
		for i := range want {
			if sink.hdr[i] != want[i] {
				t.Fatalf("headers = %+v, want %+v", sink.hdr, want)
			}
		}
		if d := after.TotalAlloc - before.TotalAlloc; d > n/8 {
			t.Fatalf("allocated %d bytes on the Go heap for a skipped %d-byte value", d, n)
		}
	})

	t.Run("RoundTripValues", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE v (i INTEGER, f REAL, t TEXT, b BLOB, n, d DATE)")
		_, err := c.Execute(context.Background(), engine.Stmt{
			SQL: "INSERT INTO v VALUES (?, ?, ?, ?, ?, '2026-01-02')",
			Args: []engine.Value{
				intv(9223372036854775807),
				{Kind: engine.KindFloat, Float: 1.5},
				textv("héllo 世界"),
				{Kind: engine.KindBlob, Blob: []byte{0, 255}},
				{Kind: engine.KindNull},
			},
		}, &collector{})
		if err != nil {
			t.Fatal(err)
		}
		exec(t, c, "INSERT INTO v (i) VALUES (-9223372036854775808)")
		got := query(t, c, "SELECT i, f, t, b, n, d FROM v ORDER BY rowid")
		if len(got.rows) != 2 {
			t.Fatalf("rows = %d", len(got.rows))
		}
		r := got.rows[0]
		if r[0].Kind != engine.KindInt || r[0].Int != 9223372036854775807 {
			t.Errorf("int max = %+v", r[0])
		}
		if r[1].Kind != engine.KindFloat || r[1].Float != 1.5 {
			t.Errorf("float = %+v", r[1])
		}
		if r[2].Kind != engine.KindText || r[2].Text != "héllo 世界" {
			t.Errorf("text = %+v", r[2])
		}
		if r[3].Kind != engine.KindBlob || string(r[3].Blob) != "\x00\xff" {
			t.Errorf("blob = %+v", r[3])
		}
		if r[4].Kind != engine.KindNull {
			t.Errorf("null = %+v", r[4])
		}
		if r[5].Kind != engine.KindText || r[5].Text != "2026-01-02" {
			t.Errorf("date = %+v, want text 2026-01-02", r[5])
		}
		if got.rows[1][0].Int != -9223372036854775808 {
			t.Errorf("int min = %+v", got.rows[1][0])
		}
	})

	t.Run("DecltypePreserved", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE d (x DATE)")
		exec(t, c, "INSERT INTO d VALUES ('2026-01-02')")
		got := query(t, c, "SELECT x, 1+1 FROM d")
		if len(got.cols) != 2 {
			t.Fatalf("cols = %+v", got.cols)
		}
		if got.cols[0].Name != "x" || got.cols[0].Decltype == nil || *got.cols[0].Decltype != "DATE" {
			t.Errorf("col0 = %+v", got.cols[0])
		}
		if got.cols[1].Decltype != nil {
			t.Errorf("expression decltype = %q, want nil", *got.cols[1].Decltype)
		}
	})

	t.Run("AffectedAndLastInsertRowID", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE a (id INTEGER PRIMARY KEY, v)")
		res := exec(t, c, "INSERT INTO a (v) VALUES (1)")
		if res.AffectedRowCount != 1 || res.LastInsertRowID == nil || *res.LastInsertRowID != 1 {
			t.Errorf("insert 1 = %+v", res)
		}
		exec(t, c, "INSERT INTO a (v) VALUES (2)")
		exec(t, c, "INSERT INTO a (v) VALUES (3)")
		res = exec(t, c, "UPDATE a SET v = 0")
		if res.AffectedRowCount != 3 {
			t.Errorf("update affected = %d, want 3", res.AffectedRowCount)
		}
		res = exec(t, c, "INSERT INTO a (v) VALUES (4)")
		if res.LastInsertRowID == nil || *res.LastInsertRowID != 4 {
			t.Errorf("insert 4 = %+v", res)
		}
	})

	t.Run("ResetForReuse", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		r, ok := c.(engine.Resetter)
		if !ok {
			t.Fatal("conn does not implement engine.Resetter")
		}
		exec(t, c, "CREATE TABLE r (id INTEGER PRIMARY KEY, v)")
		exec(t, c, "INSERT INTO r (v) VALUES (1)")
		if strings.Contains(t.Name(), "turso") {
			if r.ResetForReuse() {
				t.Error("turso: ResetForReuse = true after an insert, want false")
			}
			fresh, ok := connect(t, db).(engine.Resetter)
			if !ok || !fresh.ResetForReuse() {
				t.Error("turso: ResetForReuse on a fresh conn = false, want true")
			}
			return
		}
		if !r.ResetForReuse() {
			t.Error("ResetForReuse = false, want true")
		}
		got := query(t, c, "SELECT last_insert_rowid()")
		if len(got.rows) != 1 || got.rows[0][0].Int != 0 {
			t.Errorf("last_insert_rowid() = %+v, want 0", got.rows)
		}
	})

	t.Run("ReleaseMemory", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		r, ok := c.(engine.MemoryReleaser)
		if !ok {
			t.Fatal("conn does not implement engine.MemoryReleaser")
		}
		exec(t, c, "CREATE TABLE m (v)")
		exec(t, c, "INSERT INTO m VALUES (1), (2)")
		query(t, c, "SELECT v FROM m")
		r.ReleaseMemory()
		got := query(t, c, "SELECT count(*) FROM m")
		if len(got.rows) != 1 || got.rows[0][0].Int != 2 {
			t.Errorf("count after ReleaseMemory = %+v, want 2", got.rows)
		}
	})

	t.Run("NamedArgsPrefixGuess", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		for _, sql := range []string{"SELECT :a", "SELECT @a", "SELECT $a"} {
			col := &collector{}
			_, err := c.Execute(context.Background(), engine.Stmt{
				SQL: sql, NamedArgs: map[string]engine.Value{"a": intv(7)}, WantRows: true,
			}, col)
			if err != nil {
				t.Fatalf("%s: %v", sql, err)
			}
			if len(col.rows) != 1 || col.rows[0][0].Int != 7 {
				t.Errorf("%s rows = %+v", sql, col.rows)
			}
		}
		col := &collector{}
		_, err := c.Execute(context.Background(), engine.Stmt{
			SQL: "SELECT :a", Args: []engine.Value{intv(1)},
			NamedArgs: map[string]engine.Value{":a": intv(2)}, WantRows: true,
		}, col)
		if err != nil {
			t.Fatal(err)
		}
		if col.rows[0][0].Int != 2 {
			t.Errorf("named should win over positional, got %+v", col.rows[0][0])
		}
	})

	t.Run("NamedArgNotFoundClipped", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		_, err := c.Execute(context.Background(), engine.Stmt{
			SQL: "SELECT 1", NamedArgs: map[string]engine.Value{strings.Repeat("n", 100000): intv(1)},
		}, &collector{})
		wantCode(t, err, "SQL_INPUT_ERROR", "")
		if msg := err.Error(); len(msg) > 400 || !strings.Contains(msg, "…") {
			t.Errorf("message of %d bytes", len(msg))
		}
	})

	t.Run("WantRowsFalse", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE w (x)")
		sink := &collector{}
		res, err := c.Execute(context.Background(), engine.Stmt{
			SQL: "INSERT INTO w VALUES (1) RETURNING x",
		}, sink)
		if err != nil {
			t.Fatal(err)
		}
		if len(sink.rows) != 0 {
			t.Errorf("sink got rows: %+v", sink.rows)
		}
		if res.AffectedRowCount != 1 {
			t.Errorf("affected = %d, want 1", res.AffectedRowCount)
		}
		if n := query(t, c, "SELECT count(*) FROM w").rows[0][0].Int; n != 1 {
			t.Errorf("count = %d, want 1", n)
		}
	})

	t.Run("ManyStatementsRejected", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT 1; SELECT 2"}, &collector{})
		wantCode(t, err, "SQL_MANY_STATEMENTS", "")
		_, err = c.Execute(context.Background(), engine.Stmt{SQL: "SELECT 1; -- trailing\n"}, &collector{})
		if err != nil {
			t.Errorf("trailing semicolon and comment: %v", err)
		}
		_, err = c.Execute(context.Background(), engine.Stmt{SQL: "  "}, &collector{})
		wantCode(t, err, "SQL_PARSE_ERROR", "")
		_, err = c.Execute(context.Background(), engine.Stmt{SQL: "SELEC 1"}, &collector{})
		wantCode(t, err, "SQL_PARSE_ERROR", "")
	})

	t.Run("ConstraintError", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE u (x UNIQUE)")
		exec(t, c, "INSERT INTO u VALUES (1)")
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO u VALUES (1)"}, &collector{})
		wantCode(t, err, "SQLITE_CONSTRAINT", "SQLITE_CONSTRAINT_UNIQUE")

		exec(t, c, "CREATE TABLE nn (unique_id NOT NULL, check_col CHECK (check_col > 0))")
		_, err = c.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO nn (unique_id, check_col) VALUES (NULL, 1)"}, &collector{})
		wantCode(t, err, "SQLITE_CONSTRAINT", "SQLITE_CONSTRAINT_NOTNULL")
	})

	t.Run("MaxPageCountEnforced", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{MaxPageCount: 8})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE big (b BLOB)")
		blob := engine.Value{Kind: engine.KindBlob, Blob: make([]byte, 3000)}
		var last error
		for i := 0; i < 10 && last == nil; i++ {
			_, last = c.Execute(context.Background(), engine.Stmt{
				SQL: "INSERT INTO big VALUES (?)", Args: []engine.Value{blob},
			}, &collector{})
		}
		wantCode(t, last, "SQLITE_FULL", "")
	})

	// fillWAL updates one row until the WAL cap refuses the write. It returns
	// the refusal, or nil if the cap was not reached.
	fillWAL := func(t *testing.T, c engine.Conn) error {
		t.Helper()
		for i := 0; i < 200; i++ {
			_, err := c.Execute(context.Background(), engine.Stmt{SQL: "UPDATE t SET b = randomblob(200000)"}, &collector{})
			if err != nil {
				var ee *engine.Error
				if !errors.As(err, &ee) || ee.Code != "SQLITE_FULL" || !strings.Contains(ee.Message, "write-ahead log is full") {
					t.Fatalf("update: %v, want the WAL cap error", err)
				}
				return err
			}
		}
		return nil
	}
	walOpts := engine.OpenOptions{MaxPageCount: 256, MaxWALFactor: 4, MinWALCapBytes: 1 << 20}

	t.Run("WALCap", func(t *testing.T) {
		db, _ := open(t, e, walOpts)
		c := connect(t, db)
		exec(t, c, "CREATE TABLE t(b)")
		exec(t, c, "INSERT INTO t VALUES (1)")
		// A reader pins the log, so neither autocheckpoint nor the writer's
		// own checkpoint can shrink it.
		reader := connect(t, db)
		exec(t, reader, "BEGIN")
		query(t, reader, "SELECT count(*) FROM t")
		if fillWAL(t, c) == nil {
			if strings.Contains(t.Name(), "turso") {
				t.Skip("turso profile: the WAL did not reach the cap")
			}
			t.Fatal("WAL grew past the cap without an error")
		}
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		// The writer's checkpoint runs on a client connection, which must
		// not deny it.
		if a, ok := c.(engine.AccessSetter); ok {
			a.SetAccess(engine.AccessReadWrite)
		}
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "UPDATE t SET b = randomblob(200000)"}, &collector{}); err != nil {
			t.Fatalf("update after the reader closed: %v", err)
		}
	})

	t.Run("WALCapManualCheckpoint", func(t *testing.T) {
		opts := walOpts
		opts.ManualCheckpoint = true
		db, path := open(t, e, opts)
		c := connect(t, db)
		exec(t, c, "CREATE TABLE t(b)")
		exec(t, c, "INSERT INTO t VALUES (1)")
		if fillWAL(t, c) == nil {
			if strings.Contains(t.Name(), "turso") {
				t.Skip("turso profile: the WAL did not reach the cap")
			}
			t.Fatal("WAL grew past the cap without an error")
		}
		// The caller checkpoints, so a refused writer does not.
		if fillWAL(t, c) == nil {
			t.Fatal("write succeeded without a checkpoint")
		}
		x, ok := connect(t, db).(engine.WALCapConn)
		if !ok {
			t.Skip("engine has no WAL cap exemption")
		}
		if !x.WALOverCap() {
			t.Fatal("WALOverCap = false past the cap")
		}
		// Writing PRAGMAs in autocommit skip the gate but not the cap.
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA user_version = 2"}, &collector{})
		wantCode(t, err, "SQLITE_FULL", "")
		query(t, c, "PRAGMA journal_mode")

		// A database whose WAL is over the cap when it opens must still open.
		db2, err := e.Open(path, opts)
		if err != nil {
			t.Fatalf("reopen over the cap: %v", err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		x.ExemptFromWALCap()
		exec(t, x.(engine.Conn), "UPDATE t SET b = randomblob(200000)")
	})

	t.Run("LengthLimits", func(t *testing.T) {
		if strings.Contains(t.Name(), "turso") {
			t.Skip("turso profile: sqlite3_limit is a stub")
		}
		db, _ := open(t, e, engine.OpenOptions{MaxValueBytes: 32 << 20, MaxSQLBytes: 10 << 20})
		c := connect(t, db)
		for _, sql := range []string{
			"SELECT length(randomblob(33554433))",
			"SELECT length(printf('%.*c', 34603008, 'x'))",
		} {
			_, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, &collector{})
			wantCode(t, err, "SQLITE_TOOBIG", "")
		}
		if got := query(t, c, "SELECT length(randomblob(16777216))").rows; len(got) != 1 || got[0][0].Int != 16777216 {
			t.Fatalf("16 MiB blob: rows = %+v", got)
		}
		sql := "SELECT length('" + strings.Repeat("x", 9<<20) + "')"
		if got := query(t, c, sql).rows; len(got) != 1 || got[0][0].Int != 9437184 {
			t.Fatalf("9 MiB literal: rows = %+v", got)
		}
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT length('" + strings.Repeat("x", 11<<20) + "')", WantRows: true}, &collector{})
		wantCode(t, err, "SQLITE_TOOBIG", "")
		for _, v := range []engine.Value{
			{Kind: engine.KindText, Text: strings.Repeat("x", 32<<20+1)},
			{Kind: engine.KindBlob, Blob: make([]byte, 32<<20+1)},
		} {
			_, err = c.Execute(context.Background(), engine.Stmt{SQL: "SELECT length(?)", Args: []engine.Value{v}, WantRows: true}, &collector{})
			wantCode(t, err, "SQLITE_TOOBIG", "")
		}
	})

	t.Run("SequenceInserts", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE q (x)")
		if _, err := c.ExecuteSequence(context.Background(),
			"INSERT INTO q VALUES (1); INSERT INTO q VALUES (2);", nil); err != nil {
			t.Fatal(err)
		}
		if n := query(t, c, "SELECT count(*) FROM q").rows[0][0].Int; n != 2 {
			t.Errorf("count = %d, want 2", n)
		}
	})

	t.Run("RejectWrites", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE rw (x)")
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO rw VALUES (1)", RejectWrites: true}, &collector{})
		if !errors.Is(err, engine.ErrWriteRejected) {
			t.Fatalf("err = %v, want ErrWriteRejected", err)
		}
		if n := query(t, c, "SELECT count(*) FROM rw").rows[0][0].Int; n != 0 {
			t.Errorf("count = %d, want 0", n)
		}
		for _, sql := range []string{"SELECT 1", "BEGIN", "SELECT count(*) FROM rw", "COMMIT", "BEGIN", "ROLLBACK"} {
			if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, RejectWrites: true, WantRows: true}, &collector{}); err != nil {
				t.Errorf("%s with RejectWrites: %v", sql, err)
			}
		}
	})

	t.Run("SequenceRejectWrites", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE sr (x)")
		reject := func(string) (engine.StmtControl, error) { return engine.StmtControl{RejectWrites: true}, nil }
		if _, err := c.ExecuteSequence(context.Background(),
			"BEGIN; SELECT count(*) FROM sr; COMMIT; SELECT 1", reject); err != nil {
			t.Fatalf("read-only sequence with rejectWrites: %v", err)
		}
		_, err := c.ExecuteSequence(context.Background(),
			"SELECT 1; INSERT INTO sr VALUES (1); INSERT INTO sr VALUES (2)", reject)
		if !errors.Is(err, engine.ErrWriteRejected) {
			t.Fatalf("err = %v, want ErrWriteRejected", err)
		}
		if n := query(t, c, "SELECT count(*) FROM sr").rows[0][0].Int; n != 0 {
			t.Errorf("count = %d, want 0", n)
		}
	})

	t.Run("RowLimitsResetPerStatement", func(t *testing.T) {
		if strings.Contains(t.Name(), "turso") {
			t.Skip("turso profile: no progress handler")
		}
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE w (x)")
		insert := func(n int) string {
			return fmt.Sprintf("WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r LIMIT %d) INSERT INTO w SELECT x FROM r", n)
		}
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: insert(1_000_000), Limits: engine.RowLimits{Written: 10000}}, nil)
		wantCode(t, err, "QUOTA_EXCEEDED", "")
		if res := exec(t, c, insert(1_000_000)); res.RowsWritten != 1_000_000 {
			t.Fatalf("insert without limits: RowsWritten = %d, want 1000000", res.RowsWritten)
		}
		perStmt := func(string) (engine.StmtControl, error) {
			return engine.StmtControl{Limits: engine.RowLimits{Written: 150000}}, nil
		}
		res, err := c.ExecuteSequence(context.Background(), insert(100_000)+"; "+insert(100_000), perStmt)
		wantCode(t, err, "QUOTA_EXCEEDED", "")
		if res.RowsWritten <= 150000 || res.RowsWritten >= 200000 {
			t.Errorf("sequence RowsWritten = %d, want in (150000, 200000)", res.RowsWritten)
		}
		if n := query(t, c, "SELECT count(*) FROM w").rows[0][0].Int; n != 1_100_000 {
			t.Errorf("count = %d, want 1100000 (second statement stopped)", n)
		}
	})

	t.Run("ExecuteDoesNotPrepareTail", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT 1; PRAGMA query_only = 1"}, &collector{})
		wantCode(t, err, "SQL_MANY_STATEMENTS", "")
		if v := query(t, c, "PRAGMA query_only").rows[0][0].Int; v != 0 {
			t.Errorf("query_only = %d, want 0", v)
		}
	})

	t.Run("SequenceCheckBeforePrepare", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		stop := errors.New("blocked")
		_, err := c.ExecuteSequence(context.Background(), "PRAGMA query_only = 1;",
			func(sql string) (engine.StmtControl, error) {
				if strings.Contains(sql, "query_only") {
					return engine.StmtControl{}, stop
				}
				return engine.StmtControl{}, nil
			})
		if !errors.Is(err, stop) {
			t.Fatalf("err = %v, want check error", err)
		}
		if v := query(t, c, "PRAGMA query_only").rows[0][0].Int; v != 0 {
			t.Errorf("query_only = %d, want 0", v)
		}
	})

	t.Run("SequenceTriggerBoundary", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		var seen []string
		_, err := c.ExecuteSequence(context.Background(),
			"CREATE TABLE t(x); CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES (1); SELECT 1; END; INSERT INTO t VALUES (0);",
			func(sql string) (engine.StmtControl, error) {
				seen = append(seen, strings.TrimSpace(sql))
				return engine.StmtControl{}, nil
			})
		if err != nil {
			t.Fatal(err)
		}
		want := []string{
			"CREATE TABLE t(x);",
			"CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES (1); SELECT 1; END;",
			"INSERT INTO t VALUES (0);",
		}
		if len(seen) != len(want) {
			t.Fatalf("seen = %q, want %q", seen, want)
		}
		for i := range want {
			if seen[i] != want[i] {
				t.Errorf("seen[%d] = %q, want %q", i, seen[i], want[i])
			}
		}
	})

	t.Run("SequenceRunsAllAndChecks", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		var seen []string
		_, err := c.ExecuteSequence(context.Background(),
			"CREATE TABLE s (x); INSERT INTO s VALUES (1);\n INSERT INTO s VALUES (2) -- end",
			func(sql string) (engine.StmtControl, error) {
				seen = append(seen, strings.TrimSpace(sql))
				return engine.StmtControl{}, nil
			})
		if err != nil {
			t.Fatal(err)
		}
		if len(seen) != 3 || !strings.HasPrefix(seen[0], "CREATE TABLE s") ||
			!strings.HasPrefix(seen[1], "INSERT INTO s VALUES (1)") ||
			!strings.HasPrefix(seen[2], "INSERT INTO s VALUES (2)") {
			t.Errorf("seen = %q", seen)
		}
		if n := query(t, c, "SELECT count(*) FROM s").rows[0][0].Int; n != 2 {
			t.Errorf("count = %d, want 2", n)
		}

		stop := errors.New("blocked")
		calls := 0
		_, err = c.ExecuteSequence(context.Background(),
			"INSERT INTO s VALUES (3); INSERT INTO s VALUES (4); INSERT INTO s VALUES (5)",
			func(string) (engine.StmtControl, error) {
				calls++
				if calls == 2 {
					return engine.StmtControl{}, stop
				}
				return engine.StmtControl{}, nil
			})
		if !errors.Is(err, stop) {
			t.Fatalf("err = %v, want check error", err)
		}
		if n := query(t, c, "SELECT count(*) FROM s").rows[0][0].Int; n != 3 {
			t.Errorf("count = %d, want 3 (stopped at second statement)", n)
		}
	})

	t.Run("AutocommitTracksTransactions", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		if !c.IsAutocommit() {
			t.Fatal("want autocommit initially")
		}
		exec(t, c, "BEGIN")
		if c.IsAutocommit() {
			t.Fatal("want no autocommit after BEGIN")
		}
		exec(t, c, "COMMIT")
		if !c.IsAutocommit() {
			t.Fatal("want autocommit after COMMIT")
		}
	})

	t.Run("CloseRollsBack", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		exec(t, c, "CREATE TABLE r (x)")
		exec(t, c, "BEGIN")
		exec(t, c, "INSERT INTO r VALUES (1)")
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		c2 := connect(t, db)
		if n := query(t, c2, "SELECT count(*) FROM r").rows[0][0].Int; n != 0 {
			t.Errorf("count = %d, want 0", n)
		}
	})

	t.Run("SecondWriterBusy", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 100 * time.Millisecond})
		a := connect(t, db)
		b := connect(t, db)
		exec(t, a, "CREATE TABLE l (x)")
		exec(t, a, "BEGIN IMMEDIATE")
		exec(t, a, "INSERT INTO l VALUES (1)")
		start := time.Now()
		_, err := b.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO l VALUES (2)"}, &collector{})
		wantCode(t, err, "SQLITE_BUSY", "")
		d := time.Since(start)
		if d < 80*time.Millisecond {
			t.Errorf("busy returned after %v, want the 100ms busy timeout to apply", d)
		}
		if d > 3*time.Second {
			t.Errorf("busy took %v", d)
		}
	})

	t.Run("WriteGateSerializesInOrder", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		a := connect(t, db)
		exec(t, a, "CREATE TABLE t (v TEXT)")
		exec(t, a, "BEGIN IMMEDIATE")
		var dones []chan error
		for _, name := range []string{"B", "C", "D"} {
			c := connect(t, db)
			c.SetBusyTimeout(5 * time.Second)
			started, done := make(chan struct{}), make(chan error, 1)
			go func() {
				close(started)
				_, err := c.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (?)", Args: []engine.Value{textv(name)}}, nil)
				done <- err
			}()
			<-started
			time.Sleep(50 * time.Millisecond)
			select {
			case err := <-done:
				t.Fatalf("writer %s finished while A held the write lock: %v", name, err)
			default:
			}
			dones = append(dones, done)
		}
		exec(t, a, "COMMIT")
		for i, done := range dones {
			if err := <-done; err != nil {
				t.Fatalf("writer %d: %v", i, err)
			}
		}
		var got []string
		for _, r := range query(t, a, "SELECT v FROM t ORDER BY rowid").rows {
			got = append(got, r[0].Text)
		}
		if strings.Join(got, ",") != "B,C,D" {
			t.Errorf("order = %v, want [B C D]", got)
		}
	})

	t.Run("WriteGateReleasesOnCommitRollbackClose", func(t *testing.T) {
		for _, end := range []string{"COMMIT", "ROLLBACK", "Close"} {
			t.Run(end, func(t *testing.T) {
				db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
				a := connect(t, db)
				b := connect(t, db)
				exec(t, a, "CREATE TABLE t (v)")
				exec(t, a, "BEGIN IMMEDIATE")
				if end == "Close" {
					if err := a.Close(); err != nil {
						t.Fatal(err)
					}
				} else {
					exec(t, a, end)
				}
				start := time.Now()
				exec(t, b, "INSERT INTO t VALUES (1)")
				if d := time.Since(start); d > 100*time.Millisecond {
					t.Errorf("insert after %s took %v", end, d)
				}
			})
		}
	})

	t.Run("WriteGateTimeout", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		a := connect(t, db)
		b := connect(t, db)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "BEGIN IMMEDIATE")
		start := time.Now()
		_, err := b.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
		d := time.Since(start)
		wantCode(t, err, "SQLITE_BUSY", "")
		if d < 250*time.Millisecond || d > 600*time.Millisecond {
			t.Errorf("busy after %v, want between 250ms and 600ms", d)
		}
	})

	t.Run("WriteGateWaitCallback", func(t *testing.T) {
		type wait struct {
			d        time.Duration
			timedOut bool
		}
		waits := make(chan wait, 4)
		db, _ := open(t, e, engine.OpenOptions{
			BusyTimeout: 300 * time.Millisecond,
			OnWriteWait: func(d time.Duration, timedOut bool) { waits <- wait{d, timedOut} },
		})
		a := connect(t, db)
		b := connect(t, db)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "INSERT INTO t VALUES (0)")
		select {
		case w := <-waits:
			t.Fatalf("callback without contention: %+v", w)
		default:
		}
		exec(t, a, "BEGIN IMMEDIATE")
		_, err := b.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
		wantCode(t, err, "SQLITE_BUSY", "")
		select {
		case w := <-waits:
			if !w.timedOut || w.d < 250*time.Millisecond {
				t.Errorf("timeout reported as %+v", w)
			}
		default:
			t.Fatal("no callback for the timed-out writer")
		}
		exec(t, a, "COMMIT")
		// A writer that reaches the gate only after the commit does not wait,
		// so the contention is retried until a wait is reported.
		b.SetBusyTimeout(5 * time.Second)
		for attempt := 0; ; attempt++ {
			exec(t, a, "BEGIN IMMEDIATE")
			done := make(chan error, 1)
			go func() {
				_, err := b.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (2)"}, nil)
				done <- err
			}()
			time.Sleep(50 * time.Millisecond)
			exec(t, a, "COMMIT")
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			select {
			case w := <-waits:
				if w.timedOut || w.d <= 0 {
					t.Errorf("wait reported as %+v", w)
				}
				return
			default:
			}
			if attempt == 9 {
				t.Fatal("no callback for a writer that waited")
			}
		}
	})

	t.Run("WriteGateDoesNotBlockReaders", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		a := connect(t, db)
		b := connect(t, db)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "INSERT INTO t VALUES (1)")
		exec(t, a, "BEGIN IMMEDIATE")
		exec(t, a, "INSERT INTO t VALUES (2)")
		start := time.Now()
		n := query(t, b, "SELECT count(*) FROM t").rows[0][0].Int
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Errorf("read took %v", d)
		}
		if n != 1 {
			t.Errorf("count = %d, want 1", n)
		}
	})

	t.Run("WriteGateContext", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		a := connect(t, db)
		b := connect(t, db)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "BEGIN IMMEDIATE")
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := b.Execute(ctx, engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
		wantCode(t, err, "SQLITE_INTERRUPT", "")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error %v does not unwrap to context.DeadlineExceeded", err)
		}
	})

	t.Run("WriteGatePragmaBypass", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond, MaxPageCount: 1000})
		a := connect(t, db)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "BEGIN IMMEDIATE")
		start := time.Now()
		c := connect(t, db)
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Errorf("Connect took %v", d)
		}
		start = time.Now()
		exec(t, c, "PRAGMA foreign_keys = 1")
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Errorf("PRAGMA foreign_keys = 1 took %v", d)
		}
	})

	t.Run("WriteGatePragmaInTransaction", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		x := connect(t, db)
		a := connect(t, db)
		exec(t, x, "CREATE TABLE t (v)")
		exec(t, x, "BEGIN")
		exec(t, x, "PRAGMA user_version = 7")
		started, done := make(chan struct{}), make(chan error, 1)
		go func() {
			close(started)
			_, err := a.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES ('a')"}, nil)
			done <- err
		}()
		<-started
		time.Sleep(50 * time.Millisecond)
		start := time.Now()
		_, err := x.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES ('x')"}, nil)
		if err != nil {
			t.Fatalf("insert in the transaction: %v", err)
		}
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Errorf("insert in the transaction took %v", d)
		}
		exec(t, x, "COMMIT")
		if err := <-done; err != nil {
			t.Errorf("insert after the transaction: %v", err)
		}
		if n := query(t, x, "SELECT count(*) FROM t").rows[0][0].Int; n != 2 {
			t.Errorf("count = %d, want 2", n)
		}
	})

	t.Run("WriteGateWaitShortensBusyTimeout", func(t *testing.T) {
		// db2 is a second Open of the same file, so it has its own gate: its
		// connection holds SQLite's write lock without db's gate.
		db, path := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		db2, err := e.Open(path, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		g := connect(t, db)
		a := connect(t, db)
		p := connect(t, db)
		x := connect(t, db2)
		exec(t, g, "CREATE TABLE t (v)")
		exec(t, p, "CREATE TEMP TABLE p (v)")
		exec(t, x, "BEGIN IMMEDIATE")
		// g's insert holds the gate while it waits for x's write lock, until
		// it fails busy at held.
		const held = 250 * time.Millisecond
		g.SetBusyTimeout(held)
		start := time.Now()
		gDone := make(chan error, 1)
		go func() {
			_, err := g.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
			gDone <- err
		}()
		// A write to a temp table takes the gate but not x's write lock, so it
		// fails busy only once g holds the gate.
		p.SetBusyTimeout(time.Millisecond)
		for {
			_, err := p.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO temp.p VALUES (1)"}, nil)
			if err != nil {
				wantCode(t, err, "SQLITE_BUSY", "")
				break
			}
			if time.Since(start) > held/2 {
				t.Fatal("g did not take the gate")
			}
			time.Sleep(time.Millisecond)
		}
		_, err = a.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (2)"}, nil)
		d := time.Since(start)
		wantCode(t, err, "SQLITE_BUSY", "")
		wantCode(t, <-gDone, "SQLITE_BUSY", "")
		if d < held {
			t.Errorf("busy after %v, before the gate was released at %v", d, held)
		}
		if d >= 500*time.Millisecond {
			t.Errorf("busy after %v, want under the 300ms busy timeout + 200ms", d)
		}
	})

	t.Run("WriteGateReleasedWithoutWriteLock", func(t *testing.T) {
		if strings.Contains(t.Name(), "turso") {
			t.Skip("turso profile: no sqlite3_txn_state; the gate is released only at autocommit")
		}
		db, path := open(t, e, engine.OpenOptions{BusyTimeout: 200 * time.Millisecond})
		db2, err := e.Open(path, engine.OpenOptions{BusyTimeout: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		a := connect(t, db)
		b := connect(t, db)
		x := connect(t, db2)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, x, "BEGIN IMMEDIATE")
		exec(t, a, "BEGIN")
		_, err = a.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
		wantCode(t, err, "SQLITE_BUSY", "")
		if a.IsAutocommit() {
			t.Fatal("busy insert ended the transaction")
		}
		exec(t, x, "COMMIT")
		start := time.Now()
		exec(t, b, "INSERT INTO t VALUES (2)")
		if d := time.Since(start); d >= 150*time.Millisecond {
			t.Errorf("insert took %v while a held no write lock", d)
		}
		exec(t, a, "INSERT INTO t VALUES (3)")
		start = time.Now()
		_, err = b.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (4)"}, nil)
		d := time.Since(start)
		wantCode(t, err, "SQLITE_BUSY", "")
		if d < 150*time.Millisecond {
			t.Errorf("busy after %v, want the 200ms busy timeout to apply", d)
		}
		exec(t, a, "COMMIT")
		exec(t, b, "INSERT INTO t VALUES (4)")
	})

	t.Run("WriteGateHeldUntilCommit", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 200 * time.Millisecond})
		a := connect(t, db)
		b := connect(t, db)
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "BEGIN")
		exec(t, a, "INSERT INTO t VALUES (1)")
		_, err := b.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (2)"}, nil)
		wantCode(t, err, "SQLITE_BUSY", "")
		exec(t, a, "COMMIT")
		exec(t, b, "INSERT INTO t VALUES (2)")
	})

	t.Run("SetBusyTimeout", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{BusyTimeout: 300 * time.Millisecond})
		a := connect(t, db)
		c := connect(t, db)
		c.SetBusyTimeout(150 * time.Millisecond)
		if got := query(t, c, "PRAGMA busy_timeout").rows[0][0].Int; got != 150 {
			t.Errorf("busy_timeout = %d, want 150", got)
		}
		exec(t, a, "CREATE TABLE t (v)")
		exec(t, a, "BEGIN IMMEDIATE")
		start := time.Now()
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "INSERT INTO t VALUES (1)"}, nil)
		d := time.Since(start)
		wantCode(t, err, "SQLITE_BUSY", "")
		if d >= 400*time.Millisecond {
			t.Errorf("busy after %v, want under 400ms", d)
		}
	})

	t.Run("SettingsOnEveryConnection", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{MaxPageCount: 50, BusyTimeout: 200 * time.Millisecond})
		first, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		c := connect(t, db)
		wantSync := int64(1)
		if strings.Contains(t.Name(), "turso") {
			wantSync = 2
		}
		for _, p := range []struct {
			pragma string
			want   int64
		}{
			{"PRAGMA synchronous", wantSync},
			{"PRAGMA max_page_count", 50},
			{"PRAGMA busy_timeout", 200},
		} {
			rows := query(t, c, p.pragma).rows
			if len(rows) != 1 || rows[0][0].Int != p.want {
				t.Errorf("%s = %v, want %d", p.pragma, rows, p.want)
			}
		}
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT 1", WantRows: true}, &collector{})
		wantCode(t, err, "SQLITE_INTERRUPT", "")
	})

	t.Run("ErrorMessageTruncated", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT json_extract('{}', printf('%.*c', 3000000, 'x'))"}, nil)
		var ee *engine.Error
		if !errors.As(err, &ee) {
			t.Fatalf("error = %v (%T), want *engine.Error", err, err)
		}
		const marker = "…(truncated)"
		if len(ee.Message) > 4096+len(marker) || !strings.HasSuffix(ee.Message, marker) {
			t.Fatalf("message length %d, suffix %q", len(ee.Message), ee.Message[max(0, len(ee.Message)-20):])
		}
	})

	t.Run("Authorizer", func(t *testing.T) {
		if strings.Contains(t.Name(), "turso") {
			t.Skip("turso profile: sqlite3_set_authorizer returns SQLITE_ERROR")
		}
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE t(a, b)")
		a, ok := c.(engine.AccessSetter)
		if !ok {
			t.Fatal("conn does not implement engine.AccessSetter")
		}
		denied := []string{
			"ATTACH 'x.db' AS x",
			"DETACH main",
			"CREATE TEMP TABLE tt(x)",
			"CREATE TEMP VIEW tv AS SELECT 1",
			"CREATE VIRTUAL TABLE temp.vt USING fts5vocab(main, f, row)",
			"SELECT load_extension('x')",
			"PRAGMA writable_schema = 1",
			"SELECT * FROM pragma_database_list",
			"SELECT $a('x) AS v, * FROM pragma_database_list --')",
		}
		a.SetAccess(engine.AccessReadWrite)
		for _, sql := range denied {
			_, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, &collector{})
			wantCode(t, err, "BLOCKED", "")
			_, err = c.ExecuteSequence(context.Background(), sql, nil)
			wantCode(t, err, "BLOCKED", "")
			_, err = c.Describe(context.Background(), sql)
			wantCode(t, err, "BLOCKED", "")
		}
		query(t, c, "SELECT * FROM pragma_table_info('t')")
		exec(t, c, "PRAGMA user_version = 1")

		a.SetAccess(engine.AccessReadOnly)
		_, err := c.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA user_version = 2"}, &collector{})
		wantCode(t, err, "BLOCKED", "")
		query(t, c, "PRAGMA user_version")

		a.SetAccess(engine.AccessServer)
		if v := query(t, c, "PRAGMA writable_schema").rows[0][0].Int; v != 0 {
			t.Errorf("writable_schema = %d, want 0", v)
		}
		for _, sql := range []string{"PRAGMA query_only = 1", "PRAGMA query_only = 0", "PRAGMA wal_checkpoint(TRUNCATE)", "PRAGMA journal_size_limit = 1"} {
			exec(t, c, sql)
		}
	})

	t.Run("DescribeBasics", func(t *testing.T) {
		db, _ := open(t, e, engine.OpenOptions{})
		c := connect(t, db)
		exec(t, c, "CREATE TABLE ds (id INTEGER, name TEXT)")
		d, err := c.Describe(context.Background(), "SELECT id, name FROM ds WHERE id = :id AND name = ?")
		if err != nil {
			t.Fatal(err)
		}
		if len(d.Params) != 2 || d.Params[0] == nil || *d.Params[0] != ":id" || d.Params[1] != nil {
			t.Errorf("params = %+v", d.Params)
		}
		if len(d.Cols) != 2 || d.Cols[0].Name != "id" || d.Cols[1].Name != "name" {
			t.Errorf("cols = %+v", d.Cols)
		}
		if d.IsExplain || !d.IsReadonly {
			t.Errorf("select flags = %+v", d)
		}
		d, err = c.Describe(context.Background(), "EXPLAIN SELECT 1")
		if err != nil {
			t.Fatal(err)
		}
		if !d.IsExplain || !d.IsReadonly {
			t.Errorf("explain flags = %+v", d)
		}
		d, err = c.Describe(context.Background(), "INSERT INTO ds VALUES (1, 'a')")
		if err != nil {
			t.Fatal(err)
		}
		if d.IsExplain || d.IsReadonly {
			t.Errorf("insert flags = %+v", d)
		}
		d, err = c.Describe(context.Background(), "WITH x AS (SELECT 1) INSERT INTO ds SELECT * FROM x, x")
		if err == nil && d.IsReadonly {
			t.Errorf("with-insert readonly = true")
		}
		for sql, ro := range map[string]bool{
			"PRAGMA user_version":         true,
			"PRAGMA user_version = 3":     false,
			"PRAGMA user_version(3)":      false,
			"PRAGMA main.user_version(3)": false,
			"PRAGMA journal_mode(delete)": false,
			"PRAGMA query_only(0)":        false,
		} {
			d, err := c.Describe(context.Background(), sql)
			if err != nil {
				t.Errorf("%s: %v", sql, err)
				continue
			}
			if d.IsReadonly != ro {
				t.Errorf("%s: IsReadonly = %v, want %v", sql, d.IsReadonly, ro)
			}
		}
		_, err = c.Describe(context.Background(), "SELEC")
		wantCode(t, err, "SQL_PARSE_ERROR", "")
	})
}
