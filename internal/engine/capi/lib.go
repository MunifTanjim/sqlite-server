// Package capi implements engine.Engine on the SQLite C API, loaded at
// runtime with purego. The library is either SQLite with the row-count patch
// (ProfileSQLite) or libturso_sqlite3 (ProfileTurso).
package capi

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/ebitengine/purego"
)

// Lib holds the resolved entry points of an engine library and its profile.
type Lib struct {
	profile Profile

	open            func(path string, db *uintptr, flags int32, vfs uintptr) int32
	closeDB         func(db uintptr) int32
	prepare         func(db uintptr, sql *byte, nbyte int32, stmt, tail *uintptr) int32
	step            func(stmt uintptr) int32
	reset           func(stmt uintptr) int32
	finalize        func(stmt uintptr) int32
	bindNull        func(stmt uintptr, i int32) int32
	bindInt64       func(stmt uintptr, i int32, v int64) int32
	bindDouble      func(stmt uintptr, i int32, v float64) int32
	bindText        func(stmt uintptr, i int32, p *byte, n int32, dtor uintptr) int32
	bindBlob        func(stmt uintptr, i int32, p *byte, n int32, dtor uintptr) int32
	bindParamCount  func(stmt uintptr) int32
	bindParamName   func(stmt uintptr, i int32) string
	bindParamIndex  func(stmt uintptr, name string) int32
	columnCount     func(stmt uintptr) int32
	columnName      func(stmt uintptr, i int32) uintptr
	columnDecltype  func(stmt uintptr, i int32) uintptr
	columnType      func(stmt uintptr, i int32) int32
	columnInt64     func(stmt uintptr, i int32) int64
	columnDouble    func(stmt uintptr, i int32) float64
	columnText      func(stmt uintptr, i int32) uintptr
	columnBlob      func(stmt uintptr, i int32) uintptr
	columnBytes     func(stmt uintptr, i int32) int32
	changes         func(db uintptr) int32
	lastInsertRowid func(db uintptr) int64
	// setLastInsertRowid is nil in the turso profile, whose library does not
	// export sqlite3_set_last_insert_rowid.
	setLastInsertRowid func(db uintptr, id int64)
	// dbReleaseMemory is nil in the turso profile, whose library does not
	// export sqlite3_db_release_memory.
	dbReleaseMemory func(db uintptr) int32
	// txnState is nil in the turso profile, whose library does not export
	// sqlite3_txn_state.
	txnState func(db, schema uintptr) int32
	// limit and hardHeapLimit are nil in the turso profile: its library
	// stubs these functions, and calling a stub aborts the process.
	limit         func(db uintptr, id, v int32) int32
	hardHeapLimit func(n int64) int64
	// progressHandler is nil in the turso profile, which never calls it.
	progressHandler func(db uintptr, n int32, cb, ud uintptr)
	// setAuthorizer is nil in the turso profile, where it returns SQLITE_ERROR.
	setAuthorizer    func(db, cb, ud uintptr) int32
	getAutocommit    func(db uintptr) int32
	busyTimeout      func(db uintptr, ms int32) int32
	errmsg           func(db uintptr) uintptr
	extendedErrcode  func(db uintptr) int32
	stmtReadonly     func(stmt uintptr) int32
	stmtStatus       func(stmt uintptr, op, reset int32) int32
	free             func(p uintptr)
	interrupt        func(db uintptr)
	libversionNumber func() int32
}

// Profile selects the engine library a Lib is loaded from and the behaviours
// where the libraries differ.
type Profile string

const (
	// ProfileSQLite is upstream SQLite with the row-count patch.
	ProfileSQLite Profile = "sqlite"
	// ProfileTurso is libturso_sqlite3.
	ProfileTurso Profile = "turso"
)

func (p Profile) libName() string {
	name := "libsqlite_server_sqlite3"
	if p == ProfileTurso {
		name = "libturso_sqlite3"
	}
	if runtime.GOOS == "darwin" {
		return name + ".dylib"
	}
	return name + ".so"
}

// DefaultLibPath returns the first existing path of the library for p among:
// next to the running executable, ../lib/<goos>_<goarch>/ relative to the
// executable (the release layout), and lib/<goos>_<goarch>/ under the working
// directory. When none exists it returns the path next to the executable.
func DefaultLibPath(p Profile) string {
	name := p.libName()
	platform := runtime.GOOS + "_" + runtime.GOARCH
	first := name
	var candidates []string
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		first = filepath.Join(dir, name)
		candidates = append(candidates, first, filepath.Join(dir, "..", "lib", platform, name))
	}
	candidates = append(candidates, filepath.Join("lib", platform, name))
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			if abs, err := filepath.Abs(c); err == nil {
				return abs
			}
			return c
		}
	}
	return first
}

// tursoMarkerSymbol is exported by libturso_sqlite3 and not by SQLite. The
// turso profile requires it and the sqlite profile refuses it.
const tursoMarkerSymbol = "turso_enable_experimental"

// sqliteVersionNumber is the pinned SQLite 3.54.1 as sqlite3_libversion_number
// reports it. Keep it in step with SQLITE_VER in scripts/build-engine.sh.
const sqliteVersionNumber = 3054001

// Load opens the library at path and resolves every required symbol. The
// error names the path and, when a symbol is missing, the first one.
//
// The turso profile requires the Turso marker symbol. The sqlite profile
// requires its absence and probes an in-memory database for the row counters
// of the patch, which unpatched SQLite lacks.
func Load(path string, p Profile) (_ *Lib, err error) {
	if p != ProfileSQLite && p != ProfileTurso {
		return nil, fmt.Errorf("%s: unknown profile %q (want %s or %s)", path, p, ProfileSQLite, ProfileTurso)
	}
	h, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		// dlopen messages usually name the path already.
		if strings.Contains(err.Error(), path) {
			return nil, err
		}
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	defer func() {
		if err != nil {
			_ = purego.Dlclose(h)
		}
	}()
	_, markerErr := purego.Dlsym(h, tursoMarkerSymbol)
	switch {
	case p == ProfileTurso && markerErr != nil:
		return nil, fmt.Errorf("%s: missing symbol %s, not a Turso library: %w", path, tursoMarkerSymbol, markerErr)
	case p == ProfileSQLite && markerErr == nil:
		return nil, fmt.Errorf("%s: exports %s, a Turso library and not SQLite", path, tursoMarkerSymbol)
	}
	l := &Lib{profile: p}
	for _, s := range []struct {
		name string
		fn   any
	}{
		{"sqlite3_open_v2", &l.open},
		{"sqlite3_close", &l.closeDB},
		{"sqlite3_prepare_v2", &l.prepare},
		{"sqlite3_step", &l.step},
		{"sqlite3_reset", &l.reset},
		{"sqlite3_finalize", &l.finalize},
		{"sqlite3_bind_null", &l.bindNull},
		{"sqlite3_bind_int64", &l.bindInt64},
		{"sqlite3_bind_double", &l.bindDouble},
		{"sqlite3_bind_text", &l.bindText},
		{"sqlite3_bind_blob", &l.bindBlob},
		{"sqlite3_bind_parameter_count", &l.bindParamCount},
		{"sqlite3_bind_parameter_name", &l.bindParamName},
		{"sqlite3_bind_parameter_index", &l.bindParamIndex},
		{"sqlite3_column_count", &l.columnCount},
		{"sqlite3_column_name", &l.columnName},
		{"sqlite3_column_decltype", &l.columnDecltype},
		{"sqlite3_column_type", &l.columnType},
		{"sqlite3_column_int64", &l.columnInt64},
		{"sqlite3_column_double", &l.columnDouble},
		{"sqlite3_column_text", &l.columnText},
		{"sqlite3_column_blob", &l.columnBlob},
		{"sqlite3_column_bytes", &l.columnBytes},
		{"sqlite3_changes", &l.changes},
		{"sqlite3_last_insert_rowid", &l.lastInsertRowid},
		{"sqlite3_get_autocommit", &l.getAutocommit},
		{"sqlite3_busy_timeout", &l.busyTimeout},
		{"sqlite3_errmsg", &l.errmsg},
		{"sqlite3_extended_errcode", &l.extendedErrcode},
		{"sqlite3_stmt_readonly", &l.stmtReadonly},
		{"sqlite3_stmt_status", &l.stmtStatus},
		{"sqlite3_free", &l.free},
		{"sqlite3_interrupt", &l.interrupt},
		{"sqlite3_libversion_number", &l.libversionNumber},
	} {
		if _, err := purego.Dlsym(h, s.name); err != nil {
			return nil, fmt.Errorf("%s: missing symbol %s: %w", path, s.name, err)
		}
		purego.RegisterLibFunc(s.fn, h, s.name)
	}
	if p == ProfileSQLite {
		if _, err := purego.Dlsym(h, "sqlite3_set_last_insert_rowid"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_set_last_insert_rowid: %w", path, err)
		}
		purego.RegisterLibFunc(&l.setLastInsertRowid, h, "sqlite3_set_last_insert_rowid")
		if _, err := purego.Dlsym(h, "sqlite3_db_release_memory"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_db_release_memory: %w", path, err)
		}
		purego.RegisterLibFunc(&l.dbReleaseMemory, h, "sqlite3_db_release_memory")
		if _, err := purego.Dlsym(h, "sqlite3_txn_state"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_txn_state: %w", path, err)
		}
		purego.RegisterLibFunc(&l.txnState, h, "sqlite3_txn_state")
		if _, err := purego.Dlsym(h, "sqlite3_limit"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_limit: %w", path, err)
		}
		purego.RegisterLibFunc(&l.limit, h, "sqlite3_limit")
		if _, err := purego.Dlsym(h, "sqlite3_hard_heap_limit64"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_hard_heap_limit64: %w", path, err)
		}
		purego.RegisterLibFunc(&l.hardHeapLimit, h, "sqlite3_hard_heap_limit64")
		if _, err := purego.Dlsym(h, "sqlite3_progress_handler"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_progress_handler: %w", path, err)
		}
		purego.RegisterLibFunc(&l.progressHandler, h, "sqlite3_progress_handler")
		if _, err := purego.Dlsym(h, "sqlite3_set_authorizer"); err != nil {
			return nil, fmt.Errorf("%s: missing symbol sqlite3_set_authorizer: %w", path, err)
		}
		purego.RegisterLibFunc(&l.setAuthorizer, h, "sqlite3_set_authorizer")
		if v := int(l.libversionNumber()); v != sqliteVersionNumber {
			return nil, fmt.Errorf("%s: SQLite version %d, want %d (3.54.1)", path, v, sqliteVersionNumber)
		}
		if err := l.probeRowCounters(); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return l, nil
}

// probeRowCounters checks on a temporary in-memory database that the row
// counters of the patch move as expected: each single-row INSERT reports one
// row written, and a scan of the three rows reports three rows read. The high
// halves must read 0, which rejects a library built before the 64-bit
// counters: there aLibsqlCounter is u32[3] followed in struct Vdbe by
// char *zSql, so op 1027 reads index 3, the zeroed padding before zSql (0),
// and op 1028 reads index 4, the low half of zSql, which is non-zero for a
// statement from sqlite3_prepare_v2 (it keeps the SQL text). A change to the
// Vdbe layout around these fields, or to how statements are prepared, can
// change this.
//
// On unpatched SQLite built without SQLITE_ENABLE_API_ARMOR,
// sqlite3_stmt_status with op 1025 or 1026 reads aCounter[op], about 4 KB past
// the end of the array inside the statement's allocation. The read cannot be
// avoided without a symbol that only the patched library exports. It returns
// whatever memory sits at that offset, which does not track the statements, so
// a false accept would need leftover memory to read 1 after each of three
// INSERTs and then 3 after the SELECT.
func (l *Lib) probeRowCounters() error {
	var h uintptr
	rc := l.open(":memory:", &h, openReadWrite|openCreate, 0)
	if h != 0 {
		defer l.closeDB(h)
	}
	if rc != rcOK {
		return fmt.Errorf("probe: cannot open in-memory database (code %d)", rc)
	}
	errMissing := errors.New("missing row counters (not the patched SQLite)")
	errNarrow := errors.New("missing 64-bit row counters (rebuild the engine library with make engine)")
	if _, _, _, err := l.probeRun(h, "CREATE TABLE p(x)"); err != nil {
		return err
	}
	for i := 1; i <= 3; i++ {
		_, written, hi, err := l.probeRun(h, fmt.Sprintf("INSERT INTO p VALUES(%d)", i))
		if err != nil {
			return err
		}
		if written != 1 {
			return errMissing
		}
		if hi {
			return errNarrow
		}
	}
	read, _, hi, err := l.probeRun(h, "SELECT x FROM p")
	if err != nil {
		return err
	}
	if read != 3 {
		return errMissing
	}
	if hi {
		return errNarrow
	}
	return nil
}

// probeRun steps sql to the end on h and returns its rows-read and
// rows-written counters (low halves), and whether either high half is set.
func (l *Lib) probeRun(h uintptr, sql string) (read, written int32, hi bool, err error) {
	buf := cstring(sql)
	var st, tail uintptr
	rc := l.prepare(h, &buf[0], -1, &st, &tail)
	runtime.KeepAlive(buf)
	if st != 0 {
		defer l.finalize(st)
	}
	if rc != rcOK || st == 0 {
		return 0, 0, false, fmt.Errorf("probe: prepare %q: code %d", sql, rc)
	}
	for {
		rc = l.step(st)
		if rc == rcDone {
			break
		}
		if rc != rcRow {
			return 0, 0, false, fmt.Errorf("probe: step %q: code %d", sql, rc)
		}
	}
	hi = l.stmtStatus(st, stmtStatusRowsReadHi, 0) != 0 || l.stmtStatus(st, stmtStatusRowsWrittenHi, 0) != 0
	return l.stmtStatus(st, stmtStatusRowsRead, 0), l.stmtStatus(st, stmtStatusRowsWritten, 0), hi, nil
}

// SetHardHeapLimit sets the process-wide hard heap limit of the engine
// library to n bytes. It does nothing in the turso profile.
func (l *Lib) SetHardHeapLimit(n int64) {
	if l.profile != ProfileSQLite {
		return
	}
	l.hardHeapLimit(n)
}
