package ffi

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
	turso_libs "github.com/tursodatabase/turso-go-platform-libs"
)

// package-level errors
var (
	ErrBusy         = errors.New("turso: database is busy")
	ErrInterrupt    = errors.New("turso: interrupted")
	ErrGeneric      = errors.New("turso: error")
	ErrMisuse       = errors.New("turso: API misuse")
	ErrConstraint   = errors.New("turso: constraint failed")
	ErrReadOnly     = errors.New("turso: database is readonly")
	ErrDatabaseFull = errors.New("turso: database is full")
	ErrNotADb       = errors.New("turso: not a database")
	ErrCorrupt      = errors.New("turso: database is corrupt")
)

// DefaultBusyTimeout is the default busy timeout in milliseconds (5 seconds).
// This matches common SQLite production recommendations. Set _busy_timeout=-1
// in the DSN to disable the busy handler completely.
const DefaultBusyTimeout = 5000

// define all necessary constants first
type StatusCode int32

const (
	StatusOK           StatusCode = 0
	StatusDone         StatusCode = 1
	StatusRow          StatusCode = 2
	StatusIO           StatusCode = 3
	StatusBusy         StatusCode = 4
	StatusInterrupt    StatusCode = 5
	StatusError        StatusCode = 127
	StatusMisuse       StatusCode = 128
	StatusConstraint   StatusCode = 129
	StatusReadonly     StatusCode = 130
	StatusDatabaseFull StatusCode = 131
	StatusNotADB       StatusCode = 132
	StatusCorrupt      StatusCode = 133
)

type Type int32

const (
	TypeUnknown Type = 0
	TypeInteger Type = 1
	TypeReal    Type = 2
	TypeText    Type = 3
	TypeBlob    Type = 4
	TypeNull    Type = 5
)

type TursoTracingLevel int32

const (
	TURSO_TRACING_LEVEL_ERROR TursoTracingLevel = 1
	TURSO_TRACING_LEVEL_WARN  TursoTracingLevel = 2
	TURSO_TRACING_LEVEL_INFO  TursoTracingLevel = 3
	TURSO_TRACING_LEVEL_DEBUG TursoTracingLevel = 4
	TURSO_TRACING_LEVEL_TRACE TursoTracingLevel = 5
)

// define opaque pointers as-is and accept them as exact arguments
type turso_database_t struct{}
type turso_connection_t struct{}
type turso_statement_t struct{}

type Database *turso_database_t
type Connection *turso_connection_t
type Statement *turso_statement_t

// define all public binding types
type TursoLog struct {
	Message   string
	Target    string
	File      string
	Timestamp uint64
	Line      uint
	Level     TursoTracingLevel
}

type TursoConfig struct {
	// Logger is an optional callback invoked by the library.
	Logger   func(log TursoLog)
	LogLevel string // zero-terminated C string expected by C; wrapper converts
}

type EncryptionOpts struct {
	Cipher string
	Hexkey string
}

type DatabaseConfig struct {
	// Path to the database file or ":memory:"
	Path string
	// Optional comma separated list of experimental features to enable
	ExperimentalFeatures string
	// Parameter which defines who drives the IO - callee or the caller
	AsyncIO bool
	// optional VFS parameter explicitly specifying FS backend for the database.
	// Available options are:
	// - "memory": in-memory backend
	// - "syscall": generic syscall backend
	// - "io_uring": IO uring (supported only on Linux)
	// - "experimental_win_iocp": Windows IOCP [experimental](supported only on Windows)
	Vfs string
	// optional encryption parameters
	// as encryption is experimental - ExperimentalFeatures must have "encryption" in the list
	Encryption EncryptionOpts
	// BusyTimeout in milliseconds (0 = no timeout, immediate SQLITE_BUSY)
	BusyTimeout int
}

// define all necessary private C structs
type turso_slice_ref_t struct {
	ptr uintptr
	len uintptr
}

type turso_log_t struct {
	message   uintptr // const char*
	target    uintptr // const char*
	file      uintptr // const char*
	timestamp uint64
	line      uint  // size_t
	level     int32 // turso_tracing_level_t
}

type turso_config_t struct {
	logger    uintptr // void (*logger)(const turso_log_t *log)
	log_level uintptr
}

type turso_database_config_t struct {
	async_io              uint64  // non-zero value interpreted as async IO
	path                  uintptr // const char*
	experimental_features uintptr // const char* or null
	vfs                   uintptr // const char* or null
	encryption_cipher     uintptr // const char* or null
	encryption_hexkey     uintptr // const char* or null
	page_codec            uintptr // const turso_page_codec_v1_t* or null
	open_flags            uint32
}

// C extern method types
type turso_status_code_t = int32

// then, define C extern methods
var (
	c_turso_setup                            func(config *turso_config_t, error_opt_out **byte) turso_status_code_t
	c_turso_database_new                     func(config *turso_database_config_t, database **turso_database_t, error_opt_out **byte) turso_status_code_t
	c_turso_database_open                    func(database Database, error_opt_out **byte) turso_status_code_t
	c_turso_database_connect                 func(self Database, connection **turso_connection_t, error_opt_out **byte) turso_status_code_t
	c_turso_connection_get_autocommit        func(self Connection) bool
	c_turso_connection_set_busy_timeout_ms   func(self Connection, timeout_ms int64)
	c_turso_connection_last_insert_rowid     func(self Connection) int64
	c_turso_connection_prepare_single        func(self Connection, sql string, statement **turso_statement_t, error_opt_out **byte) turso_status_code_t
	c_turso_connection_prepare_first         func(self Connection, sql string, statement **turso_statement_t, tail_idx *uintptr, error_opt_out **byte) turso_status_code_t
	c_turso_connection_close                 func(self Connection, error_opt_out **byte) turso_status_code_t
	c_turso_statement_execute                func(self Statement, rows_changes *uint64, error_opt_out **byte) turso_status_code_t
	c_turso_statement_step                   func(self Statement, error_opt_out **byte) turso_status_code_t
	c_turso_statement_run_io                 func(self Statement, error_opt_out **byte) turso_status_code_t
	c_turso_statement_reset                  func(self Statement, error_opt_out **byte) turso_status_code_t
	c_turso_statement_finalize               func(self Statement, error_opt_out **byte) turso_status_code_t
	c_turso_statement_n_change               func(self Statement) int64
	c_turso_statement_column_count           func(self Statement) int64
	c_turso_statement_column_name            func(self Statement, index uintptr) uintptr
	c_turso_statement_column_decltype        func(self Statement, index uintptr) uintptr
	c_turso_statement_row_value_kind         func(self Statement, index uintptr) int32
	c_turso_statement_row_value_bytes_count  func(self Statement, index uintptr) int64
	c_turso_statement_row_value_bytes_ptr    func(self Statement, index uintptr) uintptr
	c_turso_statement_row_value_int          func(self Statement, index uintptr) int64
	c_turso_statement_row_value_double       func(self Statement, index uintptr) float64
	c_turso_statement_named_position         func(self Statement, name string) int64
	c_turso_statement_parameters_count       func(self Statement) int64
	c_turso_statement_parameter_name         func(self Statement, index int64) uintptr
	c_turso_statement_bind_positional_null   func(self Statement, position uintptr) turso_status_code_t
	c_turso_statement_bind_positional_int    func(self Statement, position uintptr, value int64) turso_status_code_t
	c_turso_statement_bind_positional_double func(self Statement, position uintptr, value float64) turso_status_code_t
	c_turso_statement_bind_positional_blob   func(self Statement, position uintptr, ptr *byte, len uintptr) turso_status_code_t
	c_turso_statement_bind_positional_text   func(self Statement, position uintptr, ptr *byte, len uintptr) turso_status_code_t
	c_turso_str_deinit                       func(self uintptr)
	c_turso_database_deinit                  func(self Database)
	c_turso_connection_deinit                func(self Connection)
	c_turso_statement_deinit                 func(self Statement)
)

// implement a function to register extern methods from loaded lib
// DO NOT load lib - as it will be done externally
func registerTursoDb(handle uintptr) error {
	purego.RegisterLibFunc(&c_turso_setup, handle, "turso_setup")
	purego.RegisterLibFunc(&c_turso_database_new, handle, "turso_database_new")
	purego.RegisterLibFunc(&c_turso_database_open, handle, "turso_database_open")
	purego.RegisterLibFunc(&c_turso_database_connect, handle, "turso_database_connect")
	purego.RegisterLibFunc(&c_turso_connection_get_autocommit, handle, "turso_connection_get_autocommit")
	purego.RegisterLibFunc(&c_turso_connection_set_busy_timeout_ms, handle, "turso_connection_set_busy_timeout_ms")
	purego.RegisterLibFunc(&c_turso_connection_last_insert_rowid, handle, "turso_connection_last_insert_rowid")
	purego.RegisterLibFunc(&c_turso_connection_prepare_single, handle, "turso_connection_prepare_single")
	purego.RegisterLibFunc(&c_turso_connection_prepare_first, handle, "turso_connection_prepare_first")
	purego.RegisterLibFunc(&c_turso_connection_close, handle, "turso_connection_close")
	purego.RegisterLibFunc(&c_turso_statement_execute, handle, "turso_statement_execute")
	purego.RegisterLibFunc(&c_turso_statement_step, handle, "turso_statement_step")
	purego.RegisterLibFunc(&c_turso_statement_run_io, handle, "turso_statement_run_io")
	purego.RegisterLibFunc(&c_turso_statement_reset, handle, "turso_statement_reset")
	purego.RegisterLibFunc(&c_turso_statement_finalize, handle, "turso_statement_finalize")
	purego.RegisterLibFunc(&c_turso_statement_n_change, handle, "turso_statement_n_change")
	purego.RegisterLibFunc(&c_turso_statement_column_count, handle, "turso_statement_column_count")
	purego.RegisterLibFunc(&c_turso_statement_column_name, handle, "turso_statement_column_name")
	purego.RegisterLibFunc(&c_turso_statement_column_decltype, handle, "turso_statement_column_decltype")
	purego.RegisterLibFunc(&c_turso_statement_row_value_kind, handle, "turso_statement_row_value_kind")
	purego.RegisterLibFunc(&c_turso_statement_row_value_bytes_count, handle, "turso_statement_row_value_bytes_count")
	purego.RegisterLibFunc(&c_turso_statement_row_value_bytes_ptr, handle, "turso_statement_row_value_bytes_ptr")
	purego.RegisterLibFunc(&c_turso_statement_row_value_int, handle, "turso_statement_row_value_int")
	purego.RegisterLibFunc(&c_turso_statement_row_value_double, handle, "turso_statement_row_value_double")
	purego.RegisterLibFunc(&c_turso_statement_named_position, handle, "turso_statement_named_position")
	purego.RegisterLibFunc(&c_turso_statement_parameters_count, handle, "turso_statement_parameters_count")
	purego.RegisterLibFunc(&c_turso_statement_parameter_name, handle, "turso_statement_parameter_name")
	purego.RegisterLibFunc(&c_turso_statement_bind_positional_null, handle, "turso_statement_bind_positional_null")
	purego.RegisterLibFunc(&c_turso_statement_bind_positional_int, handle, "turso_statement_bind_positional_int")
	purego.RegisterLibFunc(&c_turso_statement_bind_positional_double, handle, "turso_statement_bind_positional_double")
	purego.RegisterLibFunc(&c_turso_statement_bind_positional_blob, handle, "turso_statement_bind_positional_blob")
	purego.RegisterLibFunc(&c_turso_statement_bind_positional_text, handle, "turso_statement_bind_positional_text")
	purego.RegisterLibFunc(&c_turso_str_deinit, handle, "turso_str_deinit")
	purego.RegisterLibFunc(&c_turso_database_deinit, handle, "turso_database_deinit")
	purego.RegisterLibFunc(&c_turso_connection_deinit, handle, "turso_connection_deinit")
	purego.RegisterLibFunc(&c_turso_statement_deinit, handle, "turso_statement_deinit")
	return nil
}

// Helper: map status code to default error kind
func statusToError(status StatusCode, msg string) error {
	var base error
	switch status {
	case StatusBusy:
		base = ErrBusy
	case StatusInterrupt:
		base = ErrInterrupt
	case StatusError:
		base = ErrGeneric
	case StatusMisuse:
		base = ErrMisuse
	case StatusConstraint:
		base = ErrConstraint
	case StatusReadonly:
		base = ErrReadOnly
	case StatusDatabaseFull:
		base = ErrDatabaseFull
	case StatusNotADB:
		base = ErrNotADb
	case StatusCorrupt:
		base = ErrCorrupt
	default:
		// for unknown error codes, fallback to generic
		base = ErrGeneric
	}
	if msg != "" {
		return fmt.Errorf("%w: %s", base, msg)
	}
	return base
}

func decodeAndFreeCString(p *byte) string {
	return decodeAndFreeCStringRaw(uintptr(unsafe.Pointer(p)))
}

func decodeAndFreeCStringRaw(p uintptr) string {
	if p == 0 {
		return ""
	}
	// determine length
	var n uintptr
	for {
		b := *(*byte)(unsafe.Pointer(p + n))
		if b == 0 {
			break
		}
		n++
	}
	s := string(unsafe.Slice((*byte)(unsafe.Pointer(p)), n))
	// free C-allocated string
	c_turso_str_deinit(p)
	return s
}

func decodeCStringNoFree(p uintptr) string {
	if p == 0 {
		return ""
	}
	cur := (*byte)(unsafe.Pointer(p))
	// determine length
	var n uintptr
	for {
		b := *(*byte)(unsafe.Pointer(uintptr(unsafe.Pointer(cur)) + n))
		if b == 0 {
			break
		}
		n++
	}
	return string(unsafe.Slice(cur, n))
}

func makeCStringBytes(s string) ([]byte, uintptr) {
	if s == "" {
		return nil, 0
	}
	b := make([]byte, 0, len(s)+1)
	b = append(b, s...)
	b = append(b, 0)
	return b, uintptr(unsafe.Pointer(&b[0]))
}

// ------- Logger callback plumbing --------
var (
	loggerCallback uintptr
	loggerHandler  func(TursoLog)
)

func init() {
	loggerCallback = purego.NewCallback(func(p uintptr) uintptr {
		if p == 0 || loggerHandler == nil {
			return 0
		}
		cl := (*turso_log_t)(unsafe.Pointer(p))
		log := TursoLog{
			Message:   decodeCStringNoFree(cl.message),
			Target:    decodeCStringNoFree(cl.target),
			File:      decodeCStringNoFree(cl.file),
			Timestamp: cl.timestamp,
			Line:      uint(cl.line),
			Level:     TursoTracingLevel(cl.level),
		}
		// SAFETY: strings are copied above; no freeing needed.
		loggerHandler(log)
		return 0
	})
}

// Go wrappers over imported C bindings

// turso_setup sets up global database info.
func turso_setup(config TursoConfig) error {
	var cconf turso_config_t
	// Set logger callback
	if config.Logger != nil {
		loggerHandler = config.Logger
		cconf.logger = loggerCallback
	}
	// Log level C-string pointer
	var levelBytes []byte
	levelBytes, cconf.log_level = makeCStringBytes(config.LogLevel)
	var errPtr *byte
	status := c_turso_setup(&cconf, &errPtr)
	// Keep Go memory alive during C call
	runtime.KeepAlive(levelBytes)
	if status == int32(StatusOK) {
		return nil
	}
	msg := decodeAndFreeCString(errPtr)
	return statusToError(StatusCode(status), msg)
}

// turso_database_new creates database holder but do not open it.
func turso_database_new(config DatabaseConfig) (Database, error) {
	var cconf turso_database_config_t
	var pathBytes []byte
	var expBytes []byte
	var vfsBytes []byte
	var encryptionCipherBytes []byte
	var encryptionHexkeyBytes []byte
	pathBytes, cconf.path = makeCStringBytes(config.Path)
	if config.ExperimentalFeatures != "" {
		expBytes, cconf.experimental_features = makeCStringBytes(config.ExperimentalFeatures)
	}
	if config.Vfs != "" {
		vfsBytes, cconf.vfs = makeCStringBytes(config.Vfs)
	}
	if config.Encryption.Cipher != "" {
		encryptionCipherBytes, cconf.encryption_cipher = makeCStringBytes(config.Encryption.Cipher)
	}
	if config.Encryption.Hexkey != "" {
		encryptionHexkeyBytes, cconf.encryption_hexkey = makeCStringBytes(config.Encryption.Hexkey)
	}
	cconf.async_io = 0
	if config.AsyncIO {
		cconf.async_io = 1
	}

	var db *turso_database_t
	var errPtr *byte
	status := c_turso_database_new(&cconf, &db, &errPtr)
	runtime.KeepAlive(pathBytes)
	runtime.KeepAlive(expBytes)
	runtime.KeepAlive(vfsBytes)
	runtime.KeepAlive(encryptionCipherBytes)
	runtime.KeepAlive(encryptionHexkeyBytes)
	if status == int32(StatusOK) {
		return Database(db), nil
	}
	msg := decodeAndFreeCString(errPtr)
	return nil, statusToError(StatusCode(status), msg)
}

// turso_database_open opens the database.
func turso_database_open(database Database) error {
	var errPtr *byte
	status := c_turso_database_open(database, &errPtr)
	if status == int32(StatusOK) {
		return nil
	}
	msg := decodeAndFreeCString(errPtr)
	return statusToError(StatusCode(status), msg)
}

// turso_database_connect connects to the database and returns a connection.
func turso_database_connect(self Database) (Connection, error) {
	var conn *turso_connection_t
	var errPtr *byte
	status := c_turso_database_connect(self, &conn, &errPtr)
	if status == int32(StatusOK) {
		return Connection(conn), nil
	}
	msg := decodeAndFreeCString(errPtr)
	return nil, statusToError(StatusCode(status), msg)
}

// turso_connection_get_autocommit returns the autocommit state of the connection.
func turso_connection_get_autocommit(self Connection) bool {
	return c_turso_connection_get_autocommit(self)
}

// turso_connection_set_busy_timeout_ms sets busy timeout for the connection
func turso_connection_set_busy_timeout_ms(self Connection, timeoutMs int64) {
	c_turso_connection_set_busy_timeout_ms(self, timeoutMs)
}

// turso_connection_last_insert_rowid returns last insert rowid.
func turso_connection_last_insert_rowid(self Connection) int64 {
	return c_turso_connection_last_insert_rowid(self)
}

// turso_connection_prepare_single prepares a single statement in a connection.
func turso_connection_prepare_single(self Connection, sql string) (Statement, error) {
	var stmt *turso_statement_t
	var errPtr *byte
	status := c_turso_connection_prepare_single(self, sql, &stmt, &errPtr)
	if status == int32(StatusOK) {
		return Statement(stmt), nil
	}
	msg := decodeAndFreeCString(errPtr)
	return nil, statusToError(StatusCode(status), msg)
}

// turso_connection_prepare_first prepares the first statement from a string containing multiple statements.
func turso_connection_prepare_first(self Connection, sql string) (Statement, int, error) {
	var stmt *turso_statement_t
	var tail uintptr
	var errPtr *byte
	status := c_turso_connection_prepare_first(self, sql, &stmt, &tail, &errPtr)
	if status == int32(StatusOK) {
		return Statement(stmt), int(tail), nil
	}
	msg := decodeAndFreeCString(errPtr)
	return nil, 0, statusToError(StatusCode(status), msg)
}

// turso_connection_close closes the connection preventing any further operations.
func turso_connection_close(self Connection) error {
	var errPtr *byte
	status := c_turso_connection_close(self, &errPtr)
	if status == int32(StatusOK) {
		return nil
	}
	msg := decodeAndFreeCString(errPtr)
	return statusToError(StatusCode(status), msg)
}

// turso_statement_execute executes a single statement
// * execute returns StatusDone if execution completed
// * execute returns StatusIO if async_io was set and execution needs IO in order to make progress
func turso_statement_execute(self Statement) (StatusCode, uint64, error) {
	var changes uint64
	var errPtr *byte
	status := c_turso_statement_execute(self, &changes, &errPtr)
	switch StatusCode(status) {
	case StatusOK, StatusDone, StatusRow, StatusIO:
		return StatusCode(status), changes, nil
	default:
		msg := decodeAndFreeCString(errPtr)
		return StatusCode(status), 0, statusToError(StatusCode(status), msg)
	}
}

// turso_statement_step steps statement execution once. Returns DONE, ROW, IO, or error.
func turso_statement_step(self Statement) (StatusCode, error) {
	var errPtr *byte
	status := c_turso_statement_step(self, &errPtr)
	switch StatusCode(status) {
	case StatusOK, StatusDone, StatusRow, StatusIO:
		return StatusCode(status), nil
	default:
		msg := decodeAndFreeCString(errPtr)
		return StatusCode(status), statusToError(StatusCode(status), msg)
	}
}

// turso_statement_run_io executes one iteration of underlying IO backend after StatusIO.
func turso_statement_run_io(self Statement) error {
	var errPtr *byte
	status := c_turso_statement_run_io(self, &errPtr)
	if status == int32(StatusOK) {
		return nil
	}
	msg := decodeAndFreeCString(errPtr)
	return statusToError(StatusCode(status), msg)
}

// turso_statement_reset resets a statement.
// this method must be called in order to cleanup statement resources and prepare it for re-execution
// any pending execution will be aborted - be careful and in certain cases ensure that turso_statement_finalize called before turso_statement_reset
func turso_statement_reset(self Statement) error {
	var errPtr *byte
	status := c_turso_statement_reset(self, &errPtr)
	if status == int32(StatusOK) {
		return nil
	}
	msg := decodeAndFreeCString(errPtr)
	return statusToError(StatusCode(status), msg)
}

// turso_statement_finalize finalizes a statement.
func turso_statement_finalize(self Statement) error {
	var errPtr *byte
	status := c_turso_statement_finalize(self, &errPtr)
	// Local change: the native library returns DONE on a successful finalize;
	// upstream treats only OK as success.
	if status == int32(StatusOK) || status == int32(StatusDone) {
		return nil
	}
	msg := decodeAndFreeCString(errPtr)
	return statusToError(StatusCode(status), msg)
}

// turso_statement_n_change returns amount of row modifications (insert/delete operations) made by the most recent executed statement.
func turso_statement_n_change(self Statement) int64 {
	return c_turso_statement_n_change(self)
}

// turso_statement_column_count returns the number of columns.
func turso_statement_column_count(self Statement) int64 {
	return c_turso_statement_column_count(self)
}

// turso_statement_column_name returns the column name at the index.
// The underlying C string is freed automatically.
func turso_statement_column_name(self Statement, index int) string {
	ptr := c_turso_statement_column_name(self, uintptr(index))
	return decodeAndFreeCStringRaw(ptr)
}

// turso_statement_column_decltype returns the column declared type at the index
// (e.g. "INTEGER", "TEXT", "DATETIME", etc.). Returns empty string if not available.
// The underlying C string is freed automatically.
func turso_statement_column_decltype(self Statement, index int) string {
	ptr := c_turso_statement_column_decltype(self, uintptr(index))
	if ptr == 0 {
		return ""
	}
	return decodeAndFreeCStringRaw(ptr)
}

// turso_statement_row_value_kind returns the row value kind at index.
func turso_statement_row_value_kind(self Statement, index int) Type {
	return Type(c_turso_statement_row_value_kind(self, uintptr(index)))
}

// turso_statement_row_value_bytes_count returns number of bytes for BLOB or TEXT, -1 otherwise.
func turso_statement_row_value_bytes_count(self Statement, index int) int64 {
	return c_turso_statement_row_value_bytes_count(self, uintptr(index))
}

// turso_statement_row_value_bytes_ptr returns pointer to start of BLOB/TEXT slice, or nil otherwise.
func turso_statement_row_value_bytes_ptr(self Statement, index int) uintptr {
	return c_turso_statement_row_value_bytes_ptr(self, uintptr(index))
}

// turso_statement_row_value_int returns INTEGER value at index, or 0 otherwise.
func turso_statement_row_value_int(self Statement, index int) int64 {
	return c_turso_statement_row_value_int(self, uintptr(index))
}

// turso_statement_row_value_double returns REAL value at index, or 0 otherwise.
func turso_statement_row_value_double(self Statement, index int) float64 {
	return c_turso_statement_row_value_double(self, uintptr(index))
}

// turso_statement_named_position returns named argument position in a statement.
func turso_statement_named_position(self Statement, name string) int64 {
	return c_turso_statement_named_position(self, name)
}

// turso_statement_parameters_count returns parameters count for the statement.
func turso_statement_parameters_count(self Statement) int64 {
	return c_turso_statement_parameters_count(self)
}

// turso_statement_parameter_name returns the name of the parameter at 1-based
// index, including its SQL prefix (e.g. ":name", "@name", "$name").
// Returns "" for positional-only parameters or out-of-range indices.
func turso_statement_parameter_name(self Statement, index int) string {
	ptr := c_turso_statement_parameter_name(self, int64(index))
	if ptr == 0 {
		return ""
	}
	return decodeAndFreeCStringRaw(ptr)
}

// turso_statement_bind_positional_null binds a positional argument as NULL.
func turso_statement_bind_positional_null(self Statement, position int) error {
	status := c_turso_statement_bind_positional_null(self, uintptr(position))
	if status == int32(StatusOK) {
		return nil
	}
	return statusToError(StatusCode(status), "")
}

// turso_statement_bind_positional_int binds a positional argument as INTEGER.
func turso_statement_bind_positional_int(self Statement, position int, value int64) error {
	status := c_turso_statement_bind_positional_int(self, uintptr(position), value)
	if status == int32(StatusOK) {
		return nil
	}
	return statusToError(StatusCode(status), "")
}

// turso_statement_bind_positional_double binds a positional argument as REAL.
func turso_statement_bind_positional_double(self Statement, position int, value float64) error {
	status := c_turso_statement_bind_positional_double(self, uintptr(position), value)
	if status == int32(StatusOK) {
		return nil
	}
	return statusToError(StatusCode(status), "")
}

// turso_statement_bind_positional_blob binds a positional argument as BLOB.
func turso_statement_bind_positional_blob(self Statement, position int, value []byte) error {
	var ptr *byte
	var length uintptr
	if len(value) > 0 {
		ptr = &value[0]
		length = uintptr(len(value))
	}
	status := c_turso_statement_bind_positional_blob(self, uintptr(position), ptr, length)
	if status == int32(StatusOK) {
		return nil
	}
	return statusToError(StatusCode(status), "")
}

// turso_statement_bind_positional_text binds a positional argument as TEXT.
// Note: underlying C API expects a pointer and length, not a zero-terminated string.
func turso_statement_bind_positional_text(self Statement, position int, value string) error {
	var ptr *byte
	var length uintptr
	if value != "" {
		// Point directly to string data; valid for the duration of the call.
		ptr = (*byte)(unsafe.Pointer(unsafe.StringData(value)))
		length = uintptr(len(value))
	}
	status := c_turso_statement_bind_positional_text(self, uintptr(position), ptr, length)
	if status == int32(StatusOK) {
		return nil
	}
	return statusToError(StatusCode(status), "")
}

// turso_database_deinit deallocates and closes a database.
// SAFETY: caller must ensure that no other code can concurrently or later call methods over deinited database.
func turso_database_deinit(self Database) {
	c_turso_database_deinit(self)
}

// turso_connection_deinit deallocates and closes a connection.
// SAFETY: caller must ensure that no other code can concurrently or later call methods over deinited connection.
func turso_connection_deinit(self Connection) {
	c_turso_connection_deinit(self)
}

// turso_statement_deinit deallocates and closes a statement.
// SAFETY: caller must ensure that no other code can concurrently or later call methods over deinited statement.
func turso_statement_deinit(self Statement) {
	c_turso_statement_deinit(self)
}

// Additional ergonomic helpers (the only non-direct translations):
// turso_statement_row_value_bytes returns a copy of bytes for BLOB or TEXT values, nil otherwise.
func turso_statement_row_value_bytes(self Statement, index int) []byte {
	n := c_turso_statement_row_value_bytes_count(self, uintptr(index))
	if n <= 0 {
		return nil
	}
	ptr := c_turso_statement_row_value_bytes_ptr(self, uintptr(index))
	if ptr == 0 {
		return nil
	}
	src := unsafe.Slice((*byte)(unsafe.Pointer(ptr)), n)
	dst := make([]byte, n)
	copy(dst, src)
	return dst
}

// turso_statement_row_value_text returns a copy of text for TEXT values, "" otherwise.
func turso_statement_row_value_text(self Statement, index int) string {
	n := c_turso_statement_row_value_bytes_count(self, uintptr(index))
	if n <= 0 {
		return ""
	}
	ptr := c_turso_statement_row_value_bytes_ptr(self, uintptr(index))
	if ptr == 0 {
		return ""
	}
	bs := unsafe.Slice((*byte)(unsafe.Pointer(ptr)), n)
	// converting []byte to string copies
	return string(bs)
}

var initLibrary sync.Once

// Init loads the native Turso library and registers its symbols. It is safe to
// call multiple times; it panics if the library cannot be loaded.
func Init() {
	initLibrary.Do(func() {
		library, err := turso_libs.LoadTursoLibrary(turso_libs.LoadTursoLibraryConfig{LoadStrategy: "mixed"})
		if err != nil {
			panic(fmt.Errorf("unable to load turso library: %w", err))
		}
		if err := registerTursoDb(library); err != nil {
			panic(fmt.Errorf("unable to register turso symbols: %w", err))
		}
	})
}

// Exported wrappers. Init must be called before any of them.

func DatabaseNew(cfg DatabaseConfig) (Database, error) { return turso_database_new(cfg) }
func DatabaseOpen(db Database) error                   { return turso_database_open(db) }
func DatabaseConnect(db Database) (Connection, error)  { return turso_database_connect(db) }
func DatabaseDeinit(db Database)                       { turso_database_deinit(db) }

func ConnectionGetAutocommit(c Connection) bool { return turso_connection_get_autocommit(c) }
func ConnectionSetBusyTimeoutMs(c Connection, ms int64) {
	turso_connection_set_busy_timeout_ms(c, ms)
}
func ConnectionLastInsertRowid(c Connection) int64 { return turso_connection_last_insert_rowid(c) }
func ConnectionClose(c Connection) error           { return turso_connection_close(c) }
func ConnectionDeinit(c Connection)                { turso_connection_deinit(c) }

func ConnectionPrepareSingle(c Connection, sql string) (Statement, error) {
	return turso_connection_prepare_single(c, sql)
}

// ConnectionPrepareFirst prepares the first statement of sql and returns the
// byte offset of the remaining text. The statement is nil when only whitespace
// or comments remain.
func ConnectionPrepareFirst(c Connection, sql string) (Statement, int, error) {
	return turso_connection_prepare_first(c, sql)
}

func StatementStep(s Statement) (StatusCode, error) { return turso_statement_step(s) }
func StatementRunIO(s Statement) error              { return turso_statement_run_io(s) }
func StatementReset(s Statement) error              { return turso_statement_reset(s) }
func StatementFinalize(s Statement) error           { return turso_statement_finalize(s) }
func StatementDeinit(s Statement)                   { turso_statement_deinit(s) }
func StatementNChange(s Statement) uint64           { return uint64(turso_statement_n_change(s)) }
func StatementColumnCount(s Statement) int          { return int(turso_statement_column_count(s)) }
func StatementColumnName(s Statement, i int) string { return turso_statement_column_name(s, i) }

// StatementColumnDecltype returns the declared column type, or "" if none.
func StatementColumnDecltype(s Statement, i int) string {
	return turso_statement_column_decltype(s, i)
}
func StatementParametersCount(s Statement) int { return int(turso_statement_parameters_count(s)) }

// StatementParameterName returns the 1-based parameter name including its
// prefix, or "" for positional parameters.
func StatementParameterName(s Statement, i int) string { return turso_statement_parameter_name(s, i) }

// StatementNamedPosition returns the 1-based position of a named parameter
// (name includes its prefix), or 0 if absent.
func StatementNamedPosition(s Statement, name string) int {
	return int(turso_statement_named_position(s, name))
}

func StatementBindNull(s Statement, pos int) error {
	return turso_statement_bind_positional_null(s, pos)
}
func StatementBindInt(s Statement, pos int, v int64) error {
	return turso_statement_bind_positional_int(s, pos, v)
}
func StatementBindDouble(s Statement, pos int, v float64) error {
	return turso_statement_bind_positional_double(s, pos, v)
}
func StatementBindText(s Statement, pos int, v string) error {
	return turso_statement_bind_positional_text(s, pos, v)
}
func StatementBindBlob(s Statement, pos int, v []byte) error {
	return turso_statement_bind_positional_blob(s, pos, v)
}

func StatementRowValueKind(s Statement, i int) Type { return turso_statement_row_value_kind(s, i) }
func StatementRowValueInt(s Statement, i int) int64 { return turso_statement_row_value_int(s, i) }
func StatementRowValueDouble(s Statement, i int) float64 {
	return turso_statement_row_value_double(s, i)
}

// StatementRowValueBytesCount returns the byte length of a TEXT or BLOB value, -1 otherwise.
func StatementRowValueBytesCount(s Statement, i int) int64 {
	return turso_statement_row_value_bytes_count(s, i)
}
func StatementRowValueText(s Statement, i int) string  { return turso_statement_row_value_text(s, i) }
func StatementRowValueBytes(s Statement, i int) []byte { return turso_statement_row_value_bytes(s, i) }
