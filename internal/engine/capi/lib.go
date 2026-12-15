// Package capi implements engine.Engine on the SQLite-compatible C API of
// libturso_sqlite3, loaded at runtime with purego.
package capi

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/ebitengine/purego"
)

// Lib holds the resolved entry points of libturso_sqlite3.
type Lib struct {
	open            func(path string, db *uintptr, flags int32, vfs uintptr) int32
	closeDB         func(db uintptr) int32
	prepare         func(db, sql uintptr, nbyte int32, stmt, tail *uintptr) int32
	step            func(stmt uintptr) int32
	reset           func(stmt uintptr) int32
	finalize        func(stmt uintptr) int32
	bindNull        func(stmt uintptr, i int32) int32
	bindInt64       func(stmt uintptr, i int32, v int64) int32
	bindDouble      func(stmt uintptr, i int32, v float64) int32
	bindText        func(stmt uintptr, i int32, p uintptr, n int32, dtor uintptr) int32
	bindBlob        func(stmt uintptr, i int32, p uintptr, n int32, dtor uintptr) int32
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
	getAutocommit   func(db uintptr) int32
	busyTimeout     func(db uintptr, ms int32) int32
	errmsg          func(db uintptr) string
	extendedErrcode func(db uintptr) int32
	stmtReadonly    func(stmt uintptr) int32
	stmtStatus      func(stmt uintptr, op, reset int32) int32
	free            func(p uintptr)
	interrupt       func(db uintptr)
}

// DefaultLibPath returns the library path next to the running executable.
func DefaultLibPath() string {
	ext := "so"
	if runtime.GOOS == "darwin" {
		ext = "dylib"
	}
	exe, err := os.Executable()
	if err != nil {
		return "libturso_sqlite3." + ext
	}
	return filepath.Join(filepath.Dir(exe), "libturso_sqlite3."+ext)
}

// tursoMarkerSymbol is exported by libturso_sqlite3 and not by stock SQLite.
// Every sqlite3_* symbol below also exists in stock SQLite, which passes the
// symbol check but owns column_name strings (freeing them aborts the process)
// and reports no row counters. Load requires the marker to refuse it.
const tursoMarkerSymbol = "turso_enable_experimental"

// Load opens the library at path and resolves every required symbol. The
// error names the path and, when a symbol is missing, the first one.
func Load(path string) (*Lib, error) {
	h, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		return nil, fmt.Errorf("capi: load %s: %w", path, err)
	}
	if _, err := purego.Dlsym(h, tursoMarkerSymbol); err != nil {
		return nil, fmt.Errorf("capi: load %s: missing symbol %s, not a Turso library: %w", path, tursoMarkerSymbol, err)
	}
	l := &Lib{}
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
	} {
		if _, err := purego.Dlsym(h, s.name); err != nil {
			return nil, fmt.Errorf("capi: load %s: missing symbol %s: %w", path, s.name, err)
		}
		purego.RegisterLibFunc(s.fn, h, s.name)
	}
	return l, nil
}
