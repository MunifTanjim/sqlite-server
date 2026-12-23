// Package engine defines the storage-engine interface used by the server.
package engine

import (
	"context"
	"errors"
	"time"
)

type Kind uint8

const (
	KindNull Kind = iota
	KindInt
	KindFloat
	KindText
	KindBlob
)

// Value is a single SQL value; only the field matching Kind is meaningful.
type Value struct {
	Kind  Kind
	Int   int64
	Float float64
	Text  string
	Blob  []byte
}

type Col struct {
	Name     string
	Decltype *string
}

type Stmt struct {
	SQL       string
	Args      []Value
	NamedArgs map[string]Value
	WantRows  bool
	// RejectWrites makes Execute fail with ErrWriteRejected, before stepping,
	// when the statement is not read-only. Transaction control statements
	// (BEGIN, COMMIT, END, ROLLBACK) are always allowed.
	RejectWrites bool
	// Limits stops the statement with a QUOTA_EXCEEDED error once it has
	// counted more rows than allowed. The turso profile ignores it.
	Limits RowLimits
}

// RowLimits caps the rows one statement may read and write; 0 means no limit.
// The engine checks them periodically while the statement runs, so a
// statement can count somewhat more rows than the limit before it stops.
type RowLimits struct{ Read, Written uint64 }

// QuotaExceededCode is the error code of a statement stopped or rejected by
// a rows read or rows written quota.
const QuotaExceededCode = "QUOTA_EXCEEDED"

// Messages of the QUOTA_EXCEEDED errors for rows read and rows written.
const (
	ReadQuotaMessage  = "rows read quota exceeded for this month"
	WriteQuotaMessage = "rows written quota exceeded for this month"
)

// ErrWriteRejected is returned for a non-read-only statement when
// Stmt.RejectWrites is set.
var ErrWriteRejected = errors.New("engine: statement would write")

// StmtControl is what a SequenceCheck returns for one statement:
// RejectWrites and Limits apply as in Stmt.
type StmtControl struct {
	RejectWrites bool
	Limits       RowLimits
}

// SequenceCheck is called by ExecuteSequence before each statement is prepared.
type SequenceCheck func(stmtSQL string) (StmtControl, error)

type ExecResult struct {
	AffectedRowCount uint64
	LastInsertRowID  *int64
	RowsRead         uint64
	RowsWritten      uint64
}

// RowSink receives result rows. Begin is called once before any Row call.
type RowSink interface {
	Begin(cols []Col) error
	Row(row []Value) error
}

// ValueHeader describes a result value before it is copied out of the engine.
type ValueHeader struct {
	Kind Kind
	// Len is the length in bytes of a text or blob value; 0 otherwise.
	Len int
}

// RowPeeker may be implemented by a RowSink to bound memory use. Before
// copying each row, the engine calls PeekRow with the row's value headers;
// hdr is only valid during the call. If PeekRow returns false, the row is
// not copied and Row is not called for it; the statement keeps running.
type RowPeeker interface {
	PeekRow(hdr []ValueHeader) bool
}

type DescribeResult struct {
	Params     []*string
	Cols       []Col
	IsExplain  bool
	IsReadonly bool
}

type OpenOptions struct {
	// MaxPageCount limits the database size in pages; 0 means unlimited.
	MaxPageCount uint32
	// BusyTimeout is how long a connection waits on a lock; 0 means 5000 ms.
	BusyTimeout time.Duration
	// ManualCheckpoint disables automatic WAL checkpoints on every connection
	// (wal_autocheckpoint=0) and caps the WAL file left after a manual
	// checkpoint (journal_size_limit=64 MiB). The caller checkpoints.
	ManualCheckpoint bool
	// MaxValueBytes and MaxSQLBytes cap the length of a string or blob value
	// and of an SQL statement on every connection; 0 keeps the engine default.
	// The turso profile ignores them.
	MaxValueBytes int64
	MaxSQLBytes   int64
	// MaxWALFactor caps the WAL file at MaxWALFactor times the larger of the
	// database file and the MaxPageCount size, but not below MinWALCapBytes.
	// Past the cap, writes fail with SQLITE_FULL until a checkpoint truncates
	// the WAL. 0 means no cap.
	MaxWALFactor   int
	MinWALCapBytes int64
	// OnWriteWait, if set, is called with the time waited each time a
	// statement had to wait for the database's write queue: when it got the
	// queue (timedOut false) or gave up at the busy timeout (timedOut true).
	// It runs on the statement's goroutine.
	OnWriteWait func(wait time.Duration, timedOut bool)
}

// WALCapConn is implemented by a Conn of an engine that caps the WAL. The
// backup replicator, which is the only checkpointer when OpenOptions.
// ManualCheckpoint is set, exempts its connections so that it can checkpoint
// while writes are refused.
type WALCapConn interface {
	ExemptFromWALCap()
	WALOverCap() bool
}

type Engine interface {
	Open(path string, opts OpenOptions) (DB, error)
}

type DB interface {
	Connect() (Conn, error)
	Close() error
}

type Conn interface {
	// Execute runs one statement. ExecResult counters are valid even when
	// err != nil: they cover the work done before the failure.
	Execute(ctx context.Context, s Stmt, sink RowSink) (ExecResult, error)
	// ExecuteSequence runs every statement in sql in order. check is called
	// with each statement's text before the statement is prepared, since
	// preparing applies flag pragmas such as query_only; an error from check stops
	// execution and is returned unchanged. When check returns RejectWrites,
	// the statement is treated as with Stmt.RejectWrites and a write stops
	// execution with ErrWriteRejected. Each statement's Limits are reduced by
	// the rows already counted in the sequence, to no less than 1. Statements
	// that already ran keep their effect. The result sums the counters of the
	// statements that ran.
	ExecuteSequence(ctx context.Context, sql string, check SequenceCheck) (ExecResult, error)
	Describe(ctx context.Context, sql string) (DescribeResult, error)
	IsAutocommit() bool
	// SetBusyTimeout sets how long a statement waits for a lock, including
	// the database's write queue; d <= 0 means 5000 ms.
	SetBusyTimeout(d time.Duration)
	// Close rolls back any open transaction.
	Close() error
}

// Discarder is implemented by connections that are returned to a pool on
// Close. Discard closes the underlying connection instead.
type Discarder interface {
	Discard() error
}

// Resetter is implemented by connections that carry state across statements
// outside a transaction. ResetForReuse is called before a connection is reused
// by another user; false means the connection cannot be reset and must be
// closed.
type Resetter interface {
	ResetForReuse() bool
}

// MemoryReleaser is implemented by connections that can free caches they
// rebuild on demand, such as the page cache.
type MemoryReleaser interface {
	ReleaseMemory()
}

// AccessMode selects the checks the engine applies to statements as it
// prepares them, behind the SQL policy. Only the sqlite profile applies them.
type AccessMode uint8

const (
	// AccessServer applies no checks; connections start in it. It is for
	// statements the server runs itself.
	AccessServer AccessMode = iota
	// AccessReadWrite denies what the SQL policy blocks for a client stream:
	// ATTACH, DETACH, TEMP objects, load_extension, and pragmas and pragma
	// functions outside the policy's allowlist.
	AccessReadWrite
	// AccessReadOnly is AccessReadWrite with the pragma assignments of a
	// read-only stream denied too.
	AccessReadOnly
)

// AccessSetter is implemented by connections that apply an AccessMode.
type AccessSetter interface {
	SetAccess(AccessMode)
}
