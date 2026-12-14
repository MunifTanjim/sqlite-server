// Package engine defines the storage-engine interface used by the server.
package engine

import (
	"context"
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
}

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
}

type Engine interface {
	Open(path string, opts OpenOptions) (DB, error)
}

type DB interface {
	Connect() (Conn, error)
	Close() error
}

type Conn interface {
	Execute(ctx context.Context, s Stmt, sink RowSink) (ExecResult, error)
	// ExecuteSequence runs every statement in sql in order. check is called
	// with each statement's text before it runs; an error from check stops
	// execution and is returned unchanged.
	ExecuteSequence(ctx context.Context, sql string, check func(stmtSQL string) error) error
	Describe(ctx context.Context, sql string) (DescribeResult, error)
	IsAutocommit() bool
	// Close rolls back any open transaction.
	Close() error
}
