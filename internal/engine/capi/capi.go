package capi

import (
	"context"
	"fmt"
	"math"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

const (
	defaultBusyTimeoutMs = 5000
	defaultPageSize      = 4096

	openReadWrite = 0x2
	openCreate    = 0x4

	rcOK         = 0
	rcBusy       = 5
	rcLocked     = 6
	rcNoMem      = 7
	rcReadOnly   = 8
	rcInterrupt  = 9
	rcCorrupt    = 11
	rcFull       = 13
	rcCantOpen   = 14
	rcTooBig     = 18
	rcConstraint = 19
	rcMismatch   = 20
	rcMisuse     = 21
	rcAuth       = 23
	rcNotADB     = 26
	rcRow        = 100
	rcDone       = 101

	// sqlite3_limit categories.
	limitLength    = 0
	limitSQLLength = 1

	// sqlite3_txn_state result for a write transaction.
	txnWrite = 2

	// sqlite3_stmt_status counters. In the sqlite profile the patch keeps
	// 64-bit counters: the plain codes return the low 31 bits and the _HI
	// codes the counter shifted right by 31.
	stmtStatusRowsRead      = 1025
	stmtStatusRowsWritten   = 1026
	stmtStatusRowsReadHi    = 1027
	stmtStatusRowsWrittenHi = 1028

	typeInteger = 1
	typeFloat   = 2
	typeText    = 3
	typeBlob    = 4

	// sqliteTransient makes the library copy bound text and blobs.
	sqliteTransient = ^uintptr(0)
)

// New returns an engine backed by lib.
func New(lib *Lib) engine.Engine { return capiEngine{lib: lib} }

type capiEngine struct{ lib *Lib }

func (e capiEngine) Open(path string, opts engine.OpenOptions) (engine.DB, error) {
	timeout := opts.BusyTimeout.Milliseconds()
	if timeout <= 0 {
		timeout = defaultBusyTimeoutMs
	}
	d := &db{lib: e.lib, path: path, maxPages: opts.MaxPageCount, busyMs: timeout, manualCkpt: opts.ManualCheckpoint,
		maxValueBytes: opts.MaxValueBytes, maxSQLBytes: opts.MaxSQLBytes, gate: make(chan struct{}, 1), onWriteWait: opts.OnWriteWait}
	if opts.MaxWALFactor > 0 {
		d.wal = &walCap{path: path + "-wal", dataPath: path, factor: int64(opts.MaxWALFactor), minCap: opts.MinWALCapBytes, maxPages: int64(opts.MaxPageCount)}
		d.wal.setPageSize(defaultPageSize)
	}
	c, err := d.Connect()
	if err != nil {
		return nil, err
	}
	// This connection is closed or kept as the keeper, never handed out, and
	// its setup statements must run even when the WAL is over the cap.
	c.(*conn).walExempt = true
	if d.wal != nil {
		var ps []engine.Value
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA page_size", WantRows: true}, &firstRowSink{dst: &ps}); err == nil && len(ps) == 1 && ps[0].Kind == engine.KindInt && ps[0].Int > 0 {
			d.wal.setPageSize(ps[0].Int)
		}
	}
	if e.lib.profile == ProfileSQLite {
		// journal_mode=WAL is stored in the database file, so setting it on
		// one connection applies to every later one.
		if err := setWAL(c); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	if err := verifyDurability(c, e.lib.profile); err != nil {
		_ = c.Close()
		return nil, err
	}
	if d.manualCkpt && e.lib.profile == ProfileSQLite {
		// When the last connection to a database closes, SQLite checkpoints
		// the WAL into the database and deletes it. Keeping this connection
		// open until Close keeps a WAL left by a crash, so the backup can
		// ship its frames. The read makes it open the WAL and hold a shared
		// lock on the database file, which is what stops other connections
		// from checkpointing on close.
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT count(*) FROM sqlite_schema", WantRows: true}, &firstRowSink{dst: new([]engine.Value)}); err != nil {
			_ = c.Close()
			return nil, err
		}
		d.keeper = c
		return d, nil
	}
	if err := c.Close(); err != nil {
		return nil, err
	}
	return d, nil
}

type db struct {
	lib      *Lib
	path     string
	maxPages uint32
	busyMs   int64

	manualCkpt bool
	wal        *walCap

	maxValueBytes int64
	maxSQLBytes   int64

	// gate is the write queue shared by the database's connections: a
	// connection sends to it before its first write and receives from it when
	// it no longer holds a write transaction (in the turso profile, when it is
	// back in autocommit). Blocked senders are served in FIFO order.
	gate        chan struct{}
	onWriteWait func(time.Duration, bool)

	mu     sync.Mutex
	keeper engine.Conn
}

// walCap is the WAL size limit of a database; see engine.OpenOptions.
// setPageSize is called only while the database is being opened, before the
// handle is shared, so no lock is needed.
type walCap struct {
	path, dataPath string
	factor, minCap int64
	maxPages       int64
	maxBytes       int64 // maxPages in bytes
}

func (w *walCap) setPageSize(n int64) { w.maxBytes = w.maxPages * n }

// over reports whether the WAL file is over its cap. A missing file counts
// as 0 bytes. A stat error other than a missing file also fails open: an
// unreadable size must not stop every write, and the next check retries.
func (w *walCap) over() bool {
	fi, err := os.Stat(w.path)
	if err != nil || fi.Size() <= w.minCap {
		return false
	}
	base := w.maxBytes
	if df, err := os.Stat(w.dataPath); err == nil {
		base = max(base, df.Size())
	}
	return fi.Size() > max(w.factor*base, w.minCap)
}

var errWALFull = &engine.Error{Code: "SQLITE_FULL", Message: "write-ahead log is full; writes resume after the next checkpoint"}

func setWAL(c engine.Conn) error {
	_, err := c.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA journal_mode=WAL", WantRows: true}, &firstRowSink{dst: new([]engine.Value)})
	return err
}

func verifyDurability(c engine.Conn, profile Profile) error {
	wantSync, wantSyncName := int64(1), "1 (NORMAL)"
	if profile == ProfileTurso {
		wantSync, wantSyncName = 2, "2 (FULL)"
	}
	for _, p := range []struct {
		pragma string
		ok     func(engine.Value) bool
		want   string
	}{
		{"PRAGMA journal_mode", func(v engine.Value) bool { return v.Kind == engine.KindText && strings.EqualFold(v.Text, "wal") }, "wal"},
		{"PRAGMA synchronous", func(v engine.Value) bool { return v.Kind == engine.KindInt && v.Int == wantSync }, wantSyncName},
	} {
		var got []engine.Value
		sink := &firstRowSink{dst: &got}
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: p.pragma, WantRows: true}, sink); err != nil {
			return err
		}
		if len(got) != 1 || !p.ok(got[0]) {
			return fmt.Errorf("capi: %s is %+v, want %s", p.pragma, got, p.want)
		}
	}
	return nil
}

type firstRowSink struct {
	dst  *[]engine.Value
	seen bool
}

func (s *firstRowSink) Begin([]engine.Col) error { return nil }
func (s *firstRowSink) Row(r []engine.Value) error {
	if !s.seen {
		s.seen = true
		*s.dst = append([]engine.Value(nil), r...)
	}
	return nil
}

// Connect opens a new handle on the database file and applies the busy
// timeout and max_page_count to it; the sqlite profile also sets
// synchronous=NORMAL and the value and SQL length limits. Each setting is per
// connection in SQLite. In the turso profile, handles on the same path share
// one database instance inside the engine library.
func (d *db) Connect() (engine.Conn, error) {
	var h uintptr
	rc := d.lib.open(d.path, &h, openReadWrite|openCreate, 0)
	if rc != rcOK {
		err := openError(d.lib, h, rc)
		if h != 0 {
			d.lib.closeDB(h)
		}
		return nil, err
	}
	d.lib.busyTimeout(h, int32(d.busyMs))
	c := &conn{lib: d.lib, h: h, gate: d.gate, onWriteWait: d.onWriteWait, busyMs: d.busyMs, wal: d.wal, manualCkpt: d.manualCkpt}
	if d.lib.profile == ProfileSQLite {
		c.hooksID = registerHooks(c)
		progress, authorizer := hookCallbacks()
		d.lib.progressHandler(h, progressInterval, progress, c.hooksID)
		if rc := d.lib.setAuthorizer(h, authorizer, c.hooksID); rc != rcOK {
			err := c.errorFor(rc)
			_ = c.Close()
			return nil, err
		}
		for _, l := range []struct {
			id int32
			v  int64
		}{{limitLength, d.maxValueBytes}, {limitSQLLength, d.maxSQLBytes}} {
			if l.v > 0 {
				d.lib.limit(h, l.id, int32(min(l.v, math.MaxInt32)))
			}
		}
	}
	var pragmas []string
	if d.lib.profile == ProfileSQLite {
		pragmas = append(pragmas, "PRAGMA synchronous = NORMAL")
	}
	if d.maxPages > 0 {
		pragmas = append(pragmas, fmt.Sprintf("PRAGMA max_page_count = %d", d.maxPages))
	}
	if d.manualCkpt {
		pragmas = append(pragmas, "PRAGMA wal_autocheckpoint = 0", "PRAGMA journal_size_limit = 67108864")
	}
	// Setup statements are not client writes; they must not fail on the cap.
	c.walExempt = true
	for _, sql := range pragmas {
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql}, nil); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	c.walExempt = false
	return c, nil
}

func openError(lib *Lib, h uintptr, rc int32) error {
	msg := ""
	if h != 0 {
		msg = cStringPrefix(lib.errmsg(h), maxErrorBytes)
	}
	if msg == "" {
		msg = fmt.Sprintf("cannot open database (code %d)", rc)
	}
	return mapError(rc, msg)
}

// Close closes the connection Open kept with ManualCheckpoint. Each Conn
// owns its handle, so nothing else is released. Close is idempotent.
func (d *db) Close() error {
	d.mu.Lock()
	k := d.keeper
	d.keeper = nil
	d.mu.Unlock()
	if k == nil {
		return nil
	}
	return k.Close()
}

type conn struct {
	lib    *Lib
	h      uintptr
	closed bool

	gate        chan struct{}
	onWriteWait func(time.Duration, bool)
	holding     bool
	busyMs      int64
	wal         *walCap
	// manualCkpt is set when the replicator is the only checkpointer.
	manualCkpt bool
	// walExempt skips the WAL cap for this connection.
	walExempt bool
	// shortBusy is set while the handle's busy timeout is lowered by the time
	// the current statement waited for the gate.
	shortBusy bool

	// hooksID finds the connection from its C callbacks; 0 in the turso
	// profile, which installs none.
	hooksID uintptr
	// access is read by the authorizer while statements are prepared.
	// authDenied is set when the authorizer denies an action: some denials,
	// such as of a function, fail with SQLITE_ERROR rather than SQLITE_AUTH.
	access     engine.AccessMode
	authDenied bool
	// cur is the statement run is stepping, with its row limits. quotaStop is
	// the message of the quota that stopped it, if any.
	cur       uintptr
	limits    engine.RowLimits
	quotaStop string
}

func (c *conn) IsAutocommit() bool {
	return c.closed || c.lib.getAutocommit(c.h) != 0
}

func (c *conn) SetBusyTimeout(d time.Duration) {
	if c.closed {
		return
	}
	ms := max(d.Milliseconds(), 1)
	if d <= 0 {
		ms = defaultBusyTimeoutMs
	}
	c.busyMs = ms
	c.lib.busyTimeout(c.h, int32(ms))
}

// writes reports whether st, prepared from sql, may write. SQLite does not
// mark the read form of journal_mode read-only.
func (c *conn) writes(st uintptr, sql string) bool {
	return c.lib.stmtReadonly(st) == 0 && !readsJournalMode(sql)
}

// isGatedWrite reports whether st must hold the write gate to run. A PRAGMA
// in autocommit does not: connection setup and the backup's checkpoint on its
// read connection run them while another connection holds the gate. Inside a
// transaction a writing PRAGMA keeps SQLite's write lock until the
// transaction ends, so it takes the gate like any other write.
// sqlite3_stmt_readonly is true for BEGIN, so BEGIN IMMEDIATE and EXCLUSIVE,
// which take the write lock, are matched by their words.
func (c *conn) isGatedWrite(st uintptr, sql string) bool {
	words := sqlWords(sql)
	if len(words) >= 2 && words[0] == "BEGIN" && (words[1] == "IMMEDIATE" || words[1] == "EXCLUSIVE") {
		return true
	}
	if !c.writes(st, sql) {
		return false
	}
	return len(words) == 0 || words[0] != "PRAGMA" || c.lib.getAutocommit(c.h) == 0
}

// acquireGate takes the write gate for st if it is a write and the connection
// does not hold the gate. The wait is bounded by the busy timeout and ctx. The
// time spent waiting is taken off the handle's busy timeout until
// afterStatement, so the statement's total wait stays within the timeout.
func (c *conn) acquireGate(ctx context.Context, st uintptr, sql string) error {
	if c.holding {
		return nil
	}
	gated := c.isGatedWrite(st, sql)
	// A writing PRAGMA in autocommit is not gated but still grows the WAL.
	// The assignment and call forms write; a bare `PRAGMA journal_mode` only
	// reads, although SQLite does not mark it read-only.
	if !gated && (c.lib.stmtReadonly(st) != 0 || !strings.ContainsAny(stripComments(sql), "=(")) {
		return nil
	}
	if c.wal != nil && !c.walExempt && c.wal.over() {
		// Without manual checkpoints nothing else shrinks the WAL, and
		// autocheckpoint runs only after a commit, which the cap refuses.
		if c.manualCkpt || !c.truncateWAL() {
			return errWALFull
		}
	}
	if !gated {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return interruptErr(err)
	}
	select {
	case c.gate <- struct{}{}:
		c.holding = true
		return nil
	default:
	}
	start := time.Now()
	timer := time.NewTimer(time.Duration(c.busyMs) * time.Millisecond)
	defer timer.Stop()
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return interruptErr(ctx.Err())
	case <-timer.C:
		if c.onWriteWait != nil {
			c.onWriteWait(time.Since(start), true)
		}
		return &engine.Error{Code: "SQLITE_BUSY", Message: "database is locked"}
	}
	c.holding = true
	waited := time.Since(start)
	if c.onWriteWait != nil {
		c.onWriteWait(waited, false)
	}
	if w := waited.Milliseconds(); w > 0 {
		c.lib.busyTimeout(c.h, int32(max(c.busyMs-w, 1)))
		c.shortBusy = true
	}
	return nil
}

// truncateWAL runs a TRUNCATE checkpoint on the connection and reports
// whether the WAL is under its cap afterwards. It does not wait for readers
// or writers: if one blocks the checkpoint, the write is refused.
func (c *conn) truncateWAL() bool {
	defer func(m engine.AccessMode) { c.access = m }(c.access)
	c.access = engine.AccessServer
	c.lib.busyTimeout(c.h, 0)
	defer c.lib.busyTimeout(c.h, int32(c.busyMs))
	if st, _, err := c.prepare("PRAGMA wal_checkpoint(TRUNCATE)"); err == nil && st != 0 {
		for c.lib.step(st) == rcRow {
		}
		c.release(st)
	}
	return !c.wal.over()
}

// ExemptFromWALCap lets the connection write past the WAL cap. Only the
// backup replicator's connections use it, so that it can checkpoint.
func (c *conn) ExemptFromWALCap() { c.walExempt = true }

// WALOverCap reports whether the WAL file is over its cap.
func (c *conn) WALOverCap() bool { return c.wal != nil && c.wal.over() }

// afterStatement restores the busy timeout and releases the gate if the
// connection holds no write transaction. A write that failed inside a
// transaction, for example on SQLITE_BUSY or query_only, leaves the
// transaction open without SQLite's write lock. The turso library has no
// sqlite3_txn_state, so there the gate is kept until autocommit.
func (c *conn) afterStatement() {
	if c.shortBusy {
		c.lib.busyTimeout(c.h, int32(c.busyMs))
		c.shortBusy = false
	}
	if !c.holding {
		return
	}
	if c.lib.profile == ProfileSQLite {
		if c.lib.txnState(c.h, 0) != txnWrite {
			c.releaseGate()
		}
		return
	}
	if c.lib.getAutocommit(c.h) != 0 {
		c.releaseGate()
	}
}

// SetAccess sets the checks the authorizer applies. The turso profile has no
// authorizer and only stores the mode.
func (c *conn) SetAccess(m engine.AccessMode) { c.access = m }

// ResetForReuse restores AccessServer and clears last_insert_rowid() on the
// sqlite profile. The turso library cannot clear it, so a connection that has
// inserted is not reusable.
func (c *conn) ResetForReuse() bool {
	if c.closed {
		return false
	}
	c.access = engine.AccessServer
	if c.lib.setLastInsertRowid != nil {
		c.lib.setLastInsertRowid(c.h, 0)
		return true
	}
	return c.lib.lastInsertRowid(c.h) == 0
}

// ReleaseMemory frees the page cache on the sqlite profile. The turso library
// has no equivalent, so there it does nothing.
func (c *conn) ReleaseMemory() {
	if c.closed || c.lib.dbReleaseMemory == nil {
		return
	}
	c.lib.dbReleaseMemory(c.h)
}

func (c *conn) releaseGate() {
	c.holding = false
	<-c.gate
}

func (c *conn) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	if c.lib.getAutocommit(c.h) == 0 {
		if st, _, err := c.prepare("ROLLBACK"); err == nil && st != 0 {
			c.lib.step(st)
			c.lib.finalize(st)
		}
	}
	if c.holding {
		c.releaseGate()
	}
	rc := c.lib.closeDB(c.h)
	if c.hooksID != 0 {
		unregisterHooks(c.hooksID)
	}
	if rc != rcOK {
		return mapError(rc, "cannot close connection")
	}
	return nil
}

// cstring returns s as a NUL-terminated, never-empty buffer. Callers pass
// &b[0] as a *byte. purego converts that pointer to a uintptr for the C call,
// but a pointer passed to its indirect call escapes, so the buffer is
// heap-allocated and does not move.
// Passing a uintptr instead, or a direct call the compiler can see through,
// would let the buffer stay on the goroutine stack and bring back the bug.
func cstring(s string) []byte {
	b := make([]byte, len(s)+1)
	copy(b, s)
	return b
}

// prepare compiles the first statement of sql. It returns a zero statement
// when sql holds none, and the byte offset just past the statement.
func (c *conn) prepare(sql string) (st uintptr, off int, err error) {
	buf := cstring(sql)
	var tail uintptr
	c.authDenied = false
	rc := c.lib.prepare(c.h, &buf[0], -1, &st, &tail)
	runtime.KeepAlive(buf)
	if rc != rcOK {
		return 0, 0, c.errorFor(rc)
	}
	off = int(tail - uintptr(unsafe.Pointer(&buf[0])))
	if off < 0 || off > len(sql) {
		off = len(sql)
	}
	return st, off, nil
}

// takeString copies the NUL-terminated string at p, a sqlite3_column_name or
// sqlite3_column_decltype result. In the sqlite profile the statement owns
// the string, so it is not freed. In the turso profile it is freed.
//
// OWNERSHIP (turso profile): at TURSO_REF v0.8.4, lib.rs returns
// CString::into_raw() from sqlite3_column_name and sqlite3_column_decltype
// (NULL for an empty name or no decltype), and sqlite3_free is libc::free, so
// the caller must free them.
// Recheck lib.rs on every TURSO_REF bump: if either becomes library-owned,
// this free is a double free.
func (c *conn) takeString(p uintptr) (string, bool) {
	if p == 0 {
		return "", false
	}
	n := 0
	for *(*byte)(unsafe.Add(*(*unsafe.Pointer)(unsafe.Pointer(&p)), n)) != 0 {
		n++
	}
	s := string(bytesAt(p, n))
	if c.lib.profile == ProfileTurso {
		c.lib.free(p)
	}
	return s, true
}

func (c *conn) release(st uintptr) { c.lib.finalize(st) }

func (c *conn) errorFor(rc int32) error {
	msg := ""
	if ext := c.lib.extendedErrcode(c.h); ext&0xff == rc&0xff {
		msg = cStringPrefix(c.lib.errmsg(c.h), maxErrorBytes)
	}
	if c.authDenied {
		c.authDenied = false
		rc = rcAuth
	}
	return mapError(rc, msg)
}

const (
	maxErrorBytes   = 4096
	truncatedMarker = "…(truncated)"
)

// cStringPrefix copies at most max+1 bytes of the NUL-terminated string at
// p, enough for truncateMessage to see that a longer string was cut.
func cStringPrefix(p uintptr, max int) string {
	if p == 0 {
		return ""
	}
	ptr := *(*unsafe.Pointer)(unsafe.Pointer(&p))
	n := 0
	for n <= max && *(*byte)(unsafe.Add(ptr, n)) != 0 {
		n++
	}
	return string(bytesAt(p, n))
}

// truncateMessage cuts s to at most maxErrorBytes, at a UTF-8 sequence
// boundary, and appends truncatedMarker.
func truncateMessage(s string) string {
	if len(s) <= maxErrorBytes {
		return s
	}
	i := maxErrorBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i] + truncatedMarker
}

func closedErr() error {
	return &engine.Error{Code: "SQLITE_MISUSE", Message: "connection is closed"}
}

// interruptError is an engine.Error with code SQLITE_INTERRUPT that also
// unwraps to the context error that caused it.
type interruptError struct {
	err *engine.Error
	ctx error
}

func (e *interruptError) Error() string   { return e.err.Error() }
func (e *interruptError) Unwrap() []error { return []error{e.err, e.ctx} }

func interruptErr(ctxErr error) error {
	return &interruptError{err: &engine.Error{Code: "SQLITE_INTERRUPT", Message: ctxErr.Error()}, ctx: ctxErr}
}

// step advances the statement. ctx is checked between steps. A step interrupted
// through the context returns the context's error; one stopped by a row limit
// returns QUOTA_EXCEEDED.
func (c *conn) step(ctx context.Context, st uintptr) (int32, error) {
	if err := ctx.Err(); err != nil {
		return 0, interruptErr(err)
	}
	c.authDenied = false
	rc := c.lib.step(st)
	if rc == rcRow || rc == rcDone {
		return rc, nil
	}
	if rc&0xff == rcInterrupt {
		if c.quotaStop != "" {
			return 0, &engine.Error{Code: engine.QuotaExceededCode, Message: c.quotaStop}
		}
		if err := ctx.Err(); err != nil {
			return 0, interruptErr(err)
		}
	}
	return 0, c.errorFor(rc)
}

// watch interrupts the connection when ctx ends, for as long as the returned
// function has not been called. After done returns, no interrupt can be issued
// for this watch. fired reports whether an interrupt was issued.
func (c *conn) watch(ctx context.Context) (done func() (fired bool)) {
	var mu sync.Mutex
	active, fired := true, false
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		if active {
			fired = true
			c.lib.interrupt(c.h)
		}
	})
	return func() bool {
		stop()
		mu.Lock()
		defer mu.Unlock()
		active = false
		return fired
	}
}

func (c *conn) Execute(ctx context.Context, s engine.Stmt, sink engine.RowSink) (engine.ExecResult, error) {
	if c.closed {
		return engine.ExecResult{}, closedErr()
	}
	st, off, err := c.prepare(s.SQL)
	if err != nil {
		return engine.ExecResult{}, err
	}
	if st == 0 {
		return engine.ExecResult{}, &engine.Error{Code: "SQL_PARSE_ERROR", Message: "SQL string does not contain any statement"}
	}
	// The statement is finalized first: one that stopped before completion
	// keeps its write lock until then.
	defer c.afterStatement()
	defer c.release(st)

	// The tail is not prepared: preparing applies flag pragmas such as
	// query_only.
	if !blankSQL(s.SQL[off:], true) {
		return engine.ExecResult{}, &engine.Error{Code: "SQL_MANY_STATEMENTS", Message: "SQL string contains more than one statement"}
	}

	if s.RejectWrites && c.writes(st, s.SQL) {
		return engine.ExecResult{}, engine.ErrWriteRejected
	}
	if err := c.bindArgs(st, s); err != nil {
		return engine.ExecResult{}, err
	}
	if err := c.acquireGate(ctx, st, s.SQL); err != nil {
		return engine.ExecResult{}, err
	}
	return c.run(ctx, st, isDML(s.SQL), s.WantRows, sink, s.Limits)
}

// run steps st to completion. isDML says whether the statement is an INSERT,
// UPDATE, DELETE or REPLACE: sqlite3_changes keeps the count of the last such
// statement, so it is meaningless for any other statement. In the sqlite
// profile the progress handler stops st once it exceeds limits.
func (c *conn) run(ctx context.Context, st uintptr, dml, wantRows bool, sink engine.RowSink, limits engine.RowLimits) (engine.ExecResult, error) {
	c.cur, c.limits, c.quotaStop = st, limits, ""
	defer func() { c.cur, c.limits, c.quotaStop = 0, engine.RowLimits{}, "" }()
	ncols := int(c.lib.columnCount(st))
	if wantRows && sink != nil {
		if err := sink.Begin(c.columns(st, ncols)); err != nil {
			return engine.ExecResult{}, err
		}
	}
	peeker, _ := sink.(engine.RowPeeker)
	var hdr []engine.ValueHeader
	if wantRows && peeker != nil {
		hdr = make([]engine.ValueHeader, ncols)
	}
	done := c.watch(ctx)
	err := c.stepAll(ctx, st, ncols, wantRows, sink, peeker, hdr)
	// The counters are valid after an error too. They are only read here: a
	// statement that completed is not failed for exceeding its limits.
	var res engine.ExecResult
	res.RowsRead, res.RowsWritten = c.rowCounts(st)
	if done() {
		// Turso profile: an interrupt may land just as the last step finishes.
		// The engine then leaves its interrupt flag set, which would fail the
		// connection's next statement. Finishing another statement clears it.
		//
		// The sqlite profile skips this. SQLite clears the interrupt flag
		// when a statement starts with no other statement active
		// (nVdbeActive == 0, in sqlite3Step in vdbeapi.c). The adapter runs
		// one statement at a time per connection and finalizes it before
		// Execute, ExecuteSequence or Describe returns, so a late interrupt
		// is cleared when the next statement starts and cannot fail it.
		if c.lib.profile == ProfileTurso {
			c.clearInterrupt()
		}
		// If stepAll returned nil, every step returned SQLITE_ROW or
		// SQLITE_DONE: the statement ran to completion before the interrupt
		// took effect (an interrupt that takes effect makes step return
		// SQLITE_INTERRUPT, and step checks ctx before each call). An
		// autocommit write has then committed, so report success; reporting
		// an interrupt would invite a retry that duplicates the write.
	}
	if err != nil {
		return res, err
	}
	if dml && c.lib.stmtReadonly(st) == 0 {
		res.AffectedRowCount = uint64(max(c.lib.changes(c.h), 0))
	}
	if res.AffectedRowCount > 0 {
		id := c.lib.lastInsertRowid(c.h)
		res.LastInsertRowID = &id
	}
	return res, nil
}

// rowCounts returns the rows st has read and written so far.
func (c *conn) rowCounts(st uintptr) (read, written uint64) {
	if c.lib.profile == ProfileSQLite {
		return c.counter(st, stmtStatusRowsRead, stmtStatusRowsReadHi), c.counter(st, stmtStatusRowsWritten, stmtStatusRowsWrittenHi)
	}
	// The turso library returns the counters as a C int that saturates at
	// 2^31-1 per statement, so larger counts are under-reported.
	return uint64(max(c.lib.stmtStatus(st, stmtStatusRowsRead, 0), 0)),
		uint64(max(c.lib.stmtStatus(st, stmtStatusRowsWritten, 0), 0))
}

func (c *conn) counter(st uintptr, lo, hi int32) uint64 {
	return uint64(uint32(c.lib.stmtStatus(st, hi, 0)))<<31 | uint64(uint32(c.lib.stmtStatus(st, lo, 0)))
}

// clearInterrupt runs a trivial statement to completion and ignores its
// result. It is for the turso profile only. At TURSO_REF v0.8.4, the engine clears a pending interrupt when the
// last active statement of the connection is released (statement.rs,
// clear_interrupt_if_idle), but Connection::interrupt (connection.rs) checks
// for an active statement and sets the flag without a lock, so an interrupt
// racing with the final step can leave the flag set on an idle connection.
func (c *conn) clearInterrupt() {
	st, _, err := c.prepare("SELECT 1")
	if err != nil || st == 0 {
		return
	}
	for c.lib.step(st) == rcRow {
	}
	c.lib.finalize(st)
}

func (c *conn) stepAll(ctx context.Context, st uintptr, ncols int, wantRows bool, sink engine.RowSink, peeker engine.RowPeeker, hdr []engine.ValueHeader) error {
	for {
		rc, err := c.step(ctx, st)
		if err != nil {
			return err
		}
		if rc != rcRow {
			break
		}
		if wantRows && sink != nil {
			if peeker != nil && !peeker.PeekRow(c.readHeaders(st, hdr)) {
				continue
			}
			row := make([]engine.Value, ncols)
			for i := range row {
				row[i] = c.readValue(st, int32(i))
			}
			if err := sink.Row(row); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *conn) columns(st uintptr, n int) []engine.Col {
	cols := make([]engine.Col, n)
	for i := range cols {
		cols[i].Name, _ = c.takeString(c.lib.columnName(st, int32(i)))
		if dt, ok := c.takeString(c.lib.columnDecltype(st, int32(i))); ok && dt != "" {
			cols[i].Decltype = &dt
		}
	}
	return cols
}

// readHeaders fills hdr with the kind and, for text and blob, the byte
// length of each value of the current row, without copying the values.
func (c *conn) readHeaders(st uintptr, hdr []engine.ValueHeader) []engine.ValueHeader {
	for i := range hdr {
		h := engine.ValueHeader{}
		switch c.lib.columnType(st, int32(i)) {
		case typeInteger:
			h.Kind = engine.KindInt
		case typeFloat:
			h.Kind = engine.KindFloat
		case typeText:
			h.Kind = engine.KindText
			h.Len = int(max(c.lib.columnBytes(st, int32(i)), 0))
		case typeBlob:
			h.Kind = engine.KindBlob
			h.Len = int(max(c.lib.columnBytes(st, int32(i)), 0))
		}
		hdr[i] = h
	}
	return hdr
}

// bytesAt copies n bytes at address p, which is owned by the engine library.
func bytesAt(p uintptr, n int) []byte {
	if p == 0 || n <= 0 {
		return []byte{}
	}
	// Converting through a pointer-typed variable keeps go vet quiet about
	// uintptr to unsafe.Pointer conversions of non-Go memory.
	ptr := *(*unsafe.Pointer)(unsafe.Pointer(&p))
	return append([]byte(nil), unsafe.Slice((*byte)(ptr), n)...)
}

func (c *conn) readValue(st uintptr, i int32) engine.Value {
	switch c.lib.columnType(st, i) {
	case typeInteger:
		return engine.Value{Kind: engine.KindInt, Int: c.lib.columnInt64(st, i)}
	case typeFloat:
		return engine.Value{Kind: engine.KindFloat, Float: c.lib.columnDouble(st, i)}
	case typeText:
		p := c.lib.columnText(st, i)
		n := int(c.lib.columnBytes(st, i))
		return engine.Value{Kind: engine.KindText, Text: string(bytesAt(p, n))}
	case typeBlob:
		p := c.lib.columnBlob(st, i)
		n := int(c.lib.columnBytes(st, i))
		return engine.Value{Kind: engine.KindBlob, Blob: bytesAt(p, n)}
	default:
		return engine.Value{Kind: engine.KindNull}
	}
}

func (c *conn) bindArgs(st uintptr, s engine.Stmt) error {
	for i, v := range s.Args {
		if err := c.bindValue(st, i+1, v); err != nil {
			return err
		}
	}
	for name, v := range s.NamedArgs {
		pos := c.namedPosition(st, name)
		if pos <= 0 {
			return &engine.Error{Code: "SQL_INPUT_ERROR", Message: fmt.Sprintf("named argument %q not found in statement", engine.ClipIdent(name))}
		}
		if err := c.bindValue(st, pos, v); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) namedPosition(st uintptr, name string) int {
	if strings.ContainsRune(name, 0) {
		return 0
	}
	if strings.HasPrefix(name, ":") || strings.HasPrefix(name, "@") || strings.HasPrefix(name, "$") {
		return int(c.lib.bindParamIndex(st, name))
	}
	for _, prefix := range []string{":", "@", "$"} {
		if pos := c.lib.bindParamIndex(st, prefix+name); pos > 0 {
			return int(pos)
		}
	}
	return 0
}

func (c *conn) bindValue(st uintptr, pos int, v engine.Value) error {
	var rc int32
	i := int32(pos)
	switch v.Kind {
	case engine.KindInt:
		rc = c.lib.bindInt64(st, i, v.Int)
	case engine.KindFloat:
		rc = c.lib.bindDouble(st, i, v.Float)
	case engine.KindText:
		// The buffer is never empty, so empty text binds as '' and not NULL.
		buf := cstring(v.Text)
		rc = c.lib.bindText(st, i, &buf[0], int32(len(v.Text)), sqliteTransient)
		runtime.KeepAlive(buf)
	case engine.KindBlob:
		buf := cstring(string(v.Blob))
		rc = c.lib.bindBlob(st, i, &buf[0], int32(len(v.Blob)), sqliteTransient)
		runtime.KeepAlive(buf)
	default:
		rc = c.lib.bindNull(st, i)
	}
	if rc == rcTooBig {
		return &engine.Error{Code: "SQLITE_TOOBIG", Message: fmt.Sprintf("cannot bind parameter %d: string or blob too big", pos)}
	}
	if rc != rcOK {
		return &engine.Error{Code: "SQL_INPUT_ERROR", Message: fmt.Sprintf("cannot bind parameter %d: code %d", pos, rc)}
	}
	return nil
}

func (c *conn) ExecuteSequence(ctx context.Context, sql string, check engine.SequenceCheck) (engine.ExecResult, error) {
	if c.closed {
		return engine.ExecResult{}, closedErr()
	}
	var total engine.ExecResult
	for rest := sql; rest != ""; {
		text := rest[:statementEnd(rest)]
		rest = rest[len(text):]
		if blankSQL(text, true) {
			continue
		}
		// Preparing applies flag pragmas (query_only, writable_schema, ...),
		// so check runs on the text first.
		var ctl engine.StmtControl
		if check != nil {
			var err error
			if ctl, err = check(text); err != nil {
				return total, err
			}
		}
		st, off, err := c.prepare(text)
		if err != nil {
			return total, err
		}
		if st == 0 {
			continue
		}
		if !blankSQL(text[off:], true) {
			c.release(st)
			return total, &engine.Error{Code: "SQL_MANY_STATEMENTS", Message: "SQL string contains a statement boundary the parser does not agree with"}
		}
		if ctl.RejectWrites && c.writes(st, text) {
			c.release(st)
			return total, engine.ErrWriteRejected
		}
		var res engine.ExecResult
		err = c.acquireGate(ctx, st, text)
		if err == nil {
			limits := engine.RowLimits{
				Read:    remaining(ctl.Limits.Read, total.RowsRead),
				Written: remaining(ctl.Limits.Written, total.RowsWritten),
			}
			res, err = c.run(ctx, st, false, false, nil, limits)
		}
		c.release(st)
		c.afterStatement()
		total.RowsRead += res.RowsRead
		total.RowsWritten += res.RowsWritten
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// remaining is limit less used, but at least 1 so that a used-up limit does
// not become 0, which means no limit.
func remaining(limit, used uint64) uint64 {
	if limit == 0 {
		return 0
	}
	if used >= limit {
		return 1
	}
	return limit - used
}

func (c *conn) Describe(ctx context.Context, sql string) (engine.DescribeResult, error) {
	if c.closed {
		return engine.DescribeResult{}, closedErr()
	}
	if err := ctx.Err(); err != nil {
		return engine.DescribeResult{}, interruptErr(err)
	}
	st, _, err := c.prepare(sql)
	if err != nil {
		return engine.DescribeResult{}, err
	}
	if st == 0 {
		return engine.DescribeResult{}, &engine.Error{Code: "SQL_PARSE_ERROR", Message: "SQL string does not contain any statement"}
	}
	defer c.release(st)

	n := int(c.lib.bindParamCount(st))
	params := make([]*string, n)
	for i := range params {
		if name := c.lib.bindParamName(st, int32(i+1)); name != "" {
			params[i] = &name
		}
	}
	words := sqlWords(sql)
	first := ""
	if len(words) > 0 {
		first = words[0]
	}
	return engine.DescribeResult{
		Params:     params,
		Cols:       c.columns(st, int(c.lib.columnCount(st))),
		IsExplain:  first == "EXPLAIN",
		IsReadonly: isReadonly(sql, words),
	}, nil
}

var constraintKinds = map[string]string{
	"UNIQUE":      "SQLITE_CONSTRAINT_UNIQUE",
	"NOT NULL":    "SQLITE_CONSTRAINT_NOTNULL",
	"PRIMARY KEY": "SQLITE_CONSTRAINT_PRIMARYKEY",
	"FOREIGN KEY": "SQLITE_CONSTRAINT_FOREIGNKEY",
	"CHECK":       "SQLITE_CONSTRAINT_CHECK",
}

// constraintRe matches the leading "<KIND> constraint failed" phrase only, so
// identifiers later in the message cannot change the classification.
var constraintRe = regexp.MustCompile(`(?i)\b(UNIQUE|NOT NULL|PRIMARY KEY|FOREIGN KEY|CHECK) constraint failed`)

// mapError converts a result code and the connection's error message to
// *engine.Error. msg may be empty.
func mapError(rc int32, msg string) error {
	msg = truncateMessage(msg)
	primary := rc & 0xff
	orDefault := func(def string) string {
		if msg != "" {
			return msg
		}
		return def
	}
	switch primary {
	case rcBusy:
		return &engine.Error{Code: "SQLITE_BUSY", Message: orDefault("database is busy")}
	case rcLocked:
		return &engine.Error{Code: "SQLITE_LOCKED", Message: orDefault("database table is locked")}
	case rcConstraint:
		e := &engine.Error{Code: "SQLITE_CONSTRAINT", Message: orDefault("constraint failed")}
		if m := constraintRe.FindStringSubmatch(msg); m != nil {
			e.ExtendedCode = constraintKinds[strings.ToUpper(m[1])]
		}
		return e
	case rcNoMem:
		return &engine.Error{Code: "SQLITE_NOMEM", Message: orDefault("out of memory")}
	case rcReadOnly:
		return &engine.Error{Code: "SQLITE_READONLY", Message: orDefault("database is readonly")}
	case rcFull:
		return &engine.Error{Code: "SQLITE_FULL", Message: orDefault("database is full")}
	case rcTooBig:
		return &engine.Error{Code: "SQLITE_TOOBIG", Message: orDefault("string or blob too big")}
	case rcNotADB:
		return &engine.Error{Code: "SQLITE_NOTADB", Message: orDefault("not a database")}
	case rcCorrupt:
		return &engine.Error{Code: "SQLITE_CORRUPT", Message: orDefault("database is corrupt")}
	case rcMisuse:
		return &engine.Error{Code: "SQLITE_MISUSE", Message: orDefault("API misuse")}
	case rcInterrupt:
		return &engine.Error{Code: "SQLITE_INTERRUPT", Message: orDefault("interrupted")}
	case rcCantOpen:
		return &engine.Error{Code: "SQLITE_CANTOPEN", Message: orDefault("unable to open database")}
	case rcMismatch:
		return &engine.Error{Code: "SQLITE_MISMATCH", Message: orDefault("datatype mismatch")}
	case rcAuth:
		return &engine.Error{Code: "BLOCKED", Message: orDefault("not authorized")}
	}
	native := orDefault(fmt.Sprintf("error code %d", rc))
	switch {
	// Turso reports writes under PRAGMA query_only as a parse error.
	case strings.Contains(native, "in query_only mode"):
		return &engine.Error{Code: "SQLITE_READONLY", Message: strings.TrimPrefix(native, "Parse error: ")}
	case strings.HasPrefix(native, "Parse error"), strings.Contains(native, "syntax error"):
		return &engine.Error{Code: "SQL_PARSE_ERROR", Message: native}
	case strings.Contains(strings.ToLower(native), "datatype mismatch"):
		return &engine.Error{Code: "SQLITE_MISMATCH", Message: native}
	}
	return &engine.Error{Code: "SQLITE_UNKNOWN", Message: native}
}
