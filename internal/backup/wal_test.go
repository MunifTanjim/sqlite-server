package backup

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

type valueSink struct{ rows [][]engine.Value }

func (s *valueSink) Begin([]engine.Col) error { return nil }
func (s *valueSink) Row(r []engine.Value) error {
	s.rows = append(s.rows, append([]engine.Value(nil), r...))
	return nil
}

func exec(t *testing.T, c engine.Conn, sql string) {
	t.Helper()
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql}, nil); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func queryInt(t *testing.T, c engine.Conn, sql string) int64 {
	t.Helper()
	var s valueSink
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, &s); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return s.rows[0][0].Int
}

// walFixture opens a database with automatic checkpoints disabled.
func walFixture(t *testing.T) (dbPath, walPath string, c engine.Conn) {
	t.Helper()
	eng := enginetest.Engine(t)
	dbPath = filepath.Join(t.TempDir(), "data.db")
	db, err := eng.Open(dbPath, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err = db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	exec(t, c, "PRAGMA wal_autocheckpoint = 0")
	return dbPath, dbPath + "-wal", c
}

func TestReadWALCommittedOnly(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")

	b1, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	if b1.Reset || b1.PageSize != 4096 || len(b1.Frames) == 0 {
		t.Fatalf("batch1 = reset %v pagesize %d pages %d", b1.Reset, b1.PageSize, len(b1.Frames))
	}
	if want := queryInt(t, c, "PRAGMA page_count"); int64(b1.Commit) != want {
		t.Fatalf("commit = %d, page_count = %d", b1.Commit, want)
	}
	p1 := walPages(t, walPath, b1)
	for pg, data := range p1 {
		if len(data) != 4096 {
			t.Fatalf("page %d has %d bytes", pg, len(data))
		}
	}
	if !bytes.HasPrefix(p1[1], []byte("SQLite format 3\x00")) {
		t.Fatal("page 1 is not a database header page")
	}
	if b1.End.Offset <= walHeaderSize || b1.Start.Offset != walHeaderSize {
		t.Fatalf("start %+v end %+v", b1.Start, b1.End)
	}

	exec(t, c, "INSERT INTO t (v) VALUES ('two')")
	b2, err := ReadWAL(walPath, b1.End)
	if err != nil {
		t.Fatal(err)
	}
	if b2.Start != b1.End || b2.End.Offset <= b1.End.Offset || len(b2.Frames) == 0 || b2.Reset {
		t.Fatalf("batch2 = %+v", b2)
	}
	all, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	if all.End != b2.End || all.Commit != b2.Commit {
		t.Fatalf("all = %+v, b2 = %+v", all.End, b2.End)
	}
	pAll := walPages(t, walPath, all)
	for pg, data := range walPages(t, walPath, b2) {
		if !bytes.Equal(pAll[pg], data) {
			t.Fatalf("page %d differs", pg)
		}
	}

	// An open transaction large enough to spill frames into the WAL.
	exec(t, c, "PRAGMA cache_size = 10")
	exec(t, c, "BEGIN")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 3000) INSERT INTO t (v) SELECT hex(randomblob(200)) FROM n")
	st, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() <= b2.End.Offset {
		t.Fatalf("uncommitted write did not reach the WAL (size %d, end %d)", st.Size(), b2.End.Offset)
	}
	b3, err := ReadWAL(walPath, b2.End)
	if err != nil {
		t.Fatal(err)
	}
	if len(b3.Frames) != 0 || b3.Commit != 0 || b3.End != b2.End {
		t.Fatalf("batch3 = %+v", b3)
	}
}

func TestReadWALMissing(t *testing.T) {
	b, err := ReadWAL(filepath.Join(t.TempDir(), "none-wal"), WALPos{})
	if err != nil || len(b.Frames) != 0 || b.Commit != 0 {
		t.Fatalf("batch = %+v, err = %v", b, err)
	}
	p := filepath.Join(t.TempDir(), "empty-wal")
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := ReadWAL(p, WALPos{}); err != nil || len(b.Frames) != 0 {
		t.Fatalf("batch = %+v, err = %v", b, err)
	}
}

func TestReadWALReset(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	b1, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}

	exec(t, c, "PRAGMA wal_checkpoint(TRUNCATE)")
	exec(t, c, "INSERT INTO t (v) VALUES ('two')")

	b2, err := ReadWAL(walPath, b1.End)
	if err != nil {
		t.Fatal(err)
	}
	if !b2.Reset || len(b2.Frames) == 0 || b2.Commit == 0 {
		t.Fatalf("batch = %+v", b2)
	}
	if b2.Start.Offset != walHeaderSize || (b2.Start.Salt1 == b1.End.Salt1 && b2.Start.Salt2 == b1.End.Salt2) {
		t.Fatalf("start = %+v, old end = %+v", b2.Start, b1.End)
	}
	// The new WAL carries only the second write.
	if int(b2.End.Offset-walHeaderSize)/(walFrameHeaderSize+4096) != len(b2.Frames) {
		t.Fatalf("end = %+v with %d pages", b2.End, len(b2.Frames))
	}
}

func TestReadWALRejectsCorruptFrame(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	b1, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "INSERT INTO t (v) VALUES ('two')")
	b2, err := ReadWAL(walPath, b1.End)
	if err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile(walPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	at := b2.End.Offset - 100
	var one [1]byte
	if _, err := f.ReadAt(one[:], at); err != nil {
		t.Fatal(err)
	}
	one[0] ^= 0xff
	if _, err := f.WriteAt(one[:], at); err != nil {
		t.Fatal(err)
	}

	b, err := ReadWAL(walPath, b1.End)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Frames) != 0 || b.Commit != 0 || b.End != b1.End {
		t.Fatalf("batch = %+v", b)
	}
	all, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	if all.End != b1.End || all.Commit != b1.Commit {
		t.Fatalf("all end %+v, want %+v", all.End, b1.End)
	}
}

func TestReadWALTruncated(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	b, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(walPath, b.End.Offset-1); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadWAL(walPath, b.End); !errors.Is(err, ErrWALTruncated) {
		t.Fatalf("err = %v, want ErrWALTruncated", err)
	}
}

func TestReadSnapshotMatchesDatabase(t *testing.T) {
	dbPath, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 200) INSERT INTO t (v) SELECT hex(randomblob(100)) FROM n")
	exec(t, c, "PRAGMA wal_checkpoint(PASSIVE)")
	// Restarts the WAL: the database file holds the first batch, the WAL the second.
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 100) INSERT INTO t (v) SELECT hex(randomblob(100)) FROM n")
	exec(t, c, "UPDATE t SET v = 'changed' WHERE id = 1")

	b, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	var last uint32
	pageSize, commit, err := ReadSnapshot(dbPath, walPath, b.End, func(pgno uint32, data []byte) error {
		if pgno != last+1 {
			t.Fatalf("page %d after %d", pgno, last)
		}
		last = pgno
		out.Write(data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if pageSize != 4096 || int64(commit) != queryInt(t, c, "PRAGMA page_count") || last != commit {
		t.Fatalf("pageSize %d commit %d last %d", pageSize, commit, last)
	}

	snapPath := filepath.Join(t.TempDir(), "snap.db")
	if err := os.WriteFile(snapPath, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := enginetest.Engine(t).Open(snapPath, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sc, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	if n := queryInt(t, sc, "SELECT count(*) FROM t"); n != 300 {
		t.Fatalf("rows = %d", n)
	}
	if n := queryInt(t, sc, "SELECT count(*) FROM t WHERE v = 'changed'"); n != 1 {
		t.Fatalf("changed rows = %d", n)
	}
	if n := queryInt(t, sc, "SELECT count(*) FROM pragma_integrity_check WHERE integrity_check = 'ok'"); n != 1 {
		t.Fatal("integrity check failed")
	}
}

func TestReadSnapshotDatabaseOnly(t *testing.T) {
	dbPath, _, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
	exec(t, c, "PRAGMA wal_checkpoint(TRUNCATE)")
	var n uint32
	_, commit, err := ReadSnapshot(dbPath, dbPath+"-wal", WALPos{}, func(uint32, []byte) error { n++; return nil })
	if err != nil || commit == 0 || n != commit {
		t.Fatalf("commit %d pages %d err %v", commit, n, err)
	}
}

func TestLockPgno(t *testing.T) {
	if got := lockPgno(512); got != 2097153 {
		t.Fatalf("lockPgno(512) = %d", got)
	}
	if got := lockPgno(4096); got != 262145 {
		t.Fatalf("lockPgno(4096) = %d", got)
	}
}

func TestReadWALIdleAllocatesLittle(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	b, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	var ms0, ms1 runtime.MemStats
	const runs = 100
	runtime.ReadMemStats(&ms0)
	for range runs {
		if _, err := ReadWAL(walPath, b.End); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&ms1)
	if per := (ms1.TotalAlloc - ms0.TotalAlloc) / runs; per > 16<<10 {
		t.Fatalf("idle ReadWAL allocated %d bytes per call", per)
	}
}

func TestReadWALDropsPagesPastShrunkDatabase(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 500) INSERT INTO t (v) SELECT hex(randomblob(200)) FROM n")
	b1, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "DELETE FROM t WHERE id > 5")
	exec(t, c, "VACUUM")
	b2, err := ReadWAL(walPath, b1.End)
	if err != nil {
		t.Fatal(err)
	}
	if b2.Commit >= b1.Commit {
		t.Fatalf("database did not shrink: %d -> %d", b1.Commit, b2.Commit)
	}
	for pg := range b2.Frames {
		if pg > b2.Commit {
			t.Fatalf("page %d beyond commit %d", pg, b2.Commit)
		}
	}
}

func TestReadSnapshotAtEarlierPosition(t *testing.T) {
	dbPath, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('a')")
	a, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "INSERT INTO t (v) VALUES ('b')")
	exec(t, c, "CREATE TABLE u (x)")

	var out bytes.Buffer
	_, commit, err := ReadSnapshot(dbPath, walPath, a.End, func(_ uint32, data []byte) error {
		out.Write(data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if commit != a.Commit {
		t.Fatalf("commit = %d, want %d", commit, a.Commit)
	}
	snapPath := filepath.Join(t.TempDir(), "snap.db")
	if err := os.WriteFile(snapPath, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	db, err := enginetest.Engine(t).Open(snapPath, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sc, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	if n := queryInt(t, sc, "SELECT count(*) FROM t"); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
	if n := queryInt(t, sc, "SELECT count(*) FROM sqlite_master WHERE name = 'u'"); n != 0 {
		t.Fatal("snapshot contains later table")
	}
}

// walPages reads the pages of b into memory.
func walPages(t *testing.T, walPath string, b WALBatch) map[uint32][]byte {
	t.Helper()
	out := map[uint32][]byte{}
	var last uint32
	err := ReadPages(walPath, b, func(pg uint32, data []byte) error {
		if pg <= last {
			t.Fatalf("page %d after %d", pg, last)
		}
		last = pg
		out[pg] = append([]byte(nil), data...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != len(b.Frames) {
		t.Fatalf("read %d pages of %d", len(out), len(b.Frames))
	}
	return out
}

func TestReadPagesFailsAfterRestart(t *testing.T) {
	_, walPath, c := walFixture(t)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	b, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "PRAGMA wal_checkpoint(PASSIVE)")
	exec(t, c, "INSERT INTO t (v) VALUES ('restart')")
	if err := ReadPages(walPath, b, func(uint32, []byte) error { return nil }); err == nil {
		t.Fatal("ReadPages succeeded on a restarted WAL")
	}
}

// shrinkInOneTx makes a transaction whose spilled pages lie past its final
// database size: with a tiny cache, inserted pages spill to the WAL before
// the commit, and auto_vacuum=FULL truncates the file at the commit.
func shrinkInOneTx(t *testing.T, c engine.Conn) {
	t.Helper()
	exec(t, c, "PRAGMA auto_vacuum = FULL")
	exec(t, c, "VACUUM")
	exec(t, c, "PRAGMA cache_size = 10")
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
	exec(t, c, "BEGIN")
	exec(t, c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 2000) INSERT INTO t (v) SELECT randomblob(3000) FROM n")
	exec(t, c, "DELETE FROM t")
	exec(t, c, "COMMIT")
}

func TestReadWALDropsSpilledPagesPastCommit(t *testing.T) {
	_, walPath, c := walFixture(t)
	shrinkInOneTx(t, c)
	b, err := ReadWAL(walPath, WALPos{})
	if err != nil {
		t.Fatal(err)
	}
	for pg := range b.Frames {
		if pg > b.Commit {
			t.Fatalf("page %d beyond commit %d", pg, b.Commit)
		}
	}
}
