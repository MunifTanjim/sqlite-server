// Package turso implements engine.Engine on the Turso database.
package turso

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/turso/ffi"
)

const defaultBusyTimeoutMs = 5000

// New returns the Turso engine.
func New() engine.Engine { return tursoEngine{} }

type tursoEngine struct{}

func (tursoEngine) Open(path string, opts engine.OpenOptions) (engine.DB, error) {
	ffi.Init()
	h, err := ffi.DatabaseNew(ffi.DatabaseConfig{Path: path})
	if err != nil {
		return nil, mapError(err)
	}
	if err := ffi.DatabaseOpen(h); err != nil {
		ffi.DatabaseDeinit(h)
		return nil, mapError(err)
	}
	timeout := opts.BusyTimeout.Milliseconds()
	if timeout <= 0 {
		timeout = defaultBusyTimeoutMs
	}
	d := &db{h: h, maxPages: opts.MaxPageCount, busyMs: timeout}
	if err := d.verifyDurability(); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

type db struct {
	h        ffi.Database
	maxPages uint32
	busyMs   int64
}

func (d *db) verifyDurability() error {
	c, err := d.Connect()
	if err != nil {
		return err
	}
	defer c.Close()
	for _, p := range []struct {
		pragma string
		ok     func(engine.Value) bool
		want   string
	}{
		{"PRAGMA journal_mode", func(v engine.Value) bool { return v.Kind == engine.KindText && strings.EqualFold(v.Text, "wal") }, "wal"},
		{"PRAGMA synchronous", func(v engine.Value) bool { return v.Kind == engine.KindInt && v.Int == 2 }, "2 (FULL)"},
	} {
		var got []engine.Value
		sink := &firstRowSink{dst: &got}
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: p.pragma, WantRows: true}, sink); err != nil {
			return err
		}
		if len(got) != 1 || !p.ok(got[0]) {
			return fmt.Errorf("turso: %s is %+v, want %s", p.pragma, got, p.want)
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

func (d *db) Connect() (engine.Conn, error) {
	h, err := ffi.DatabaseConnect(d.h)
	if err != nil {
		return nil, mapError(err)
	}
	c := &conn{h: h}
	ffi.ConnectionSetBusyTimeoutMs(h, d.busyMs)
	if d.maxPages > 0 {
		sql := fmt.Sprintf("PRAGMA max_page_count = %d", d.maxPages)
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql}, nil); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (d *db) Close() error {
	if d.h != nil {
		ffi.DatabaseDeinit(d.h)
		d.h = nil
	}
	return nil
}

type conn struct {
	mu     sync.Mutex
	h      ffi.Connection
	closed bool
}

func (c *conn) IsAutocommit() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed || ffi.ConnectionGetAutocommit(c.h)
}

func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if !ffi.ConnectionGetAutocommit(c.h) {
		if st, err := ffi.ConnectionPrepareSingle(c.h, "ROLLBACK"); err == nil {
			_, _ = step(context.Background(), st)
			release(st)
		}
	}
	err := ffi.ConnectionClose(c.h)
	ffi.ConnectionDeinit(c.h)
	return mapError(err)
}

func release(st ffi.Statement) {
	_ = ffi.StatementFinalize(st)
	ffi.StatementDeinit(st)
}

// step advances the statement, driving IO. ctx is checked only between steps
// and IO rounds: the Turso C ABI has no interrupt, so a single step that runs
// long (for example an aggregate over a large recursive CTE) runs to
// completion regardless of ctx.
func step(ctx context.Context, st ffi.Statement) (ffi.StatusCode, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, &engine.Error{Code: "SQLITE_INTERRUPT", Message: "interrupted: " + err.Error()}
		}
		status, err := ffi.StatementStep(st)
		if err != nil {
			return 0, mapError(err)
		}
		if status == ffi.StatusIO {
			if err := ffi.StatementRunIO(st); err != nil {
				return 0, mapError(err)
			}
			continue
		}
		return status, nil
	}
}

func (c *conn) Execute(ctx context.Context, s engine.Stmt, sink engine.RowSink) (engine.ExecResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return engine.ExecResult{}, &engine.Error{Code: "SQLITE_MISUSE", Message: "connection is closed"}
	}
	st, off, err := ffi.ConnectionPrepareFirst(c.h, s.SQL)
	if err != nil {
		return engine.ExecResult{}, mapError(err)
	}
	if st == nil {
		return engine.ExecResult{}, &engine.Error{Code: "SQL_PARSE_ERROR", Message: "SQL string does not contain any statement"}
	}
	defer release(st)

	tail := s.SQL[off:]
	if next, _, terr := ffi.ConnectionPrepareFirst(c.h, tail); terr != nil || next != nil {
		if next != nil {
			release(next)
		}
		return engine.ExecResult{}, &engine.Error{Code: "SQL_MANY_STATEMENTS", Message: "SQL string contains more than one statement"}
	}

	if err := bindArgs(st, s); err != nil {
		return engine.ExecResult{}, err
	}
	if s.RejectWrites && !isReadonlyOrTxControl(s.SQL) {
		return engine.ExecResult{}, engine.ErrWriteRejected
	}
	return c.run(ctx, st, s.WantRows, sink)
}

// isReadonlyOrTxControl reports whether sql may run when writes are rejected.
func isReadonlyOrTxControl(sql string) bool {
	words := sqlWords(sql)
	if len(words) > 0 {
		switch words[0] {
		case "BEGIN", "COMMIT", "END", "ROLLBACK":
			return true
		}
	}
	return isReadonly(sql, words)
}

func (c *conn) run(ctx context.Context, st ffi.Statement, wantRows bool, sink engine.RowSink) (engine.ExecResult, error) {
	ncols := ffi.StatementColumnCount(st)
	if wantRows && sink != nil {
		if err := sink.Begin(columns(st, ncols)); err != nil {
			return engine.ExecResult{}, err
		}
	}
	peeker, _ := sink.(engine.RowPeeker)
	var hdr []engine.ValueHeader
	if wantRows && peeker != nil {
		hdr = make([]engine.ValueHeader, ncols)
	}
	for {
		status, err := step(ctx, st)
		if err != nil {
			return engine.ExecResult{}, err
		}
		if status == ffi.StatusRow {
			if wantRows && sink != nil {
				if peeker != nil && !peeker.PeekRow(readHeaders(st, hdr)) {
					continue
				}
				row := make([]engine.Value, ncols)
				for i := range row {
					row[i] = readValue(st, i)
				}
				if err := sink.Row(row); err != nil {
					return engine.ExecResult{}, err
				}
			}
			continue
		}
		break
	}
	res := engine.ExecResult{AffectedRowCount: ffi.StatementNChange(st)}
	if res.AffectedRowCount > 0 {
		id := ffi.ConnectionLastInsertRowid(c.h)
		res.LastInsertRowID = &id
	}
	return res, nil
}

func columns(st ffi.Statement, n int) []engine.Col {
	cols := make([]engine.Col, n)
	for i := range cols {
		cols[i].Name = ffi.StatementColumnName(st, i)
		if dt := ffi.StatementColumnDecltype(st, i); dt != "" {
			cols[i].Decltype = &dt
		}
	}
	return cols
}

// readHeaders fills hdr with the kind and, for text and blob, the byte
// length of each value of the current row, without copying the values.
func readHeaders(st ffi.Statement, hdr []engine.ValueHeader) []engine.ValueHeader {
	for i := range hdr {
		h := engine.ValueHeader{}
		switch ffi.StatementRowValueKind(st, i) {
		case ffi.TypeInteger:
			h.Kind = engine.KindInt
		case ffi.TypeReal:
			h.Kind = engine.KindFloat
		case ffi.TypeText:
			h.Kind = engine.KindText
			h.Len = int(max(ffi.StatementRowValueBytesCount(st, i), 0))
		case ffi.TypeBlob:
			h.Kind = engine.KindBlob
			h.Len = int(max(ffi.StatementRowValueBytesCount(st, i), 0))
		}
		hdr[i] = h
	}
	return hdr
}

func readValue(st ffi.Statement, i int) engine.Value {
	switch ffi.StatementRowValueKind(st, i) {
	case ffi.TypeInteger:
		return engine.Value{Kind: engine.KindInt, Int: ffi.StatementRowValueInt(st, i)}
	case ffi.TypeReal:
		return engine.Value{Kind: engine.KindFloat, Float: ffi.StatementRowValueDouble(st, i)}
	case ffi.TypeText:
		return engine.Value{Kind: engine.KindText, Text: ffi.StatementRowValueText(st, i)}
	case ffi.TypeBlob:
		b := ffi.StatementRowValueBytes(st, i)
		if b == nil {
			b = []byte{}
		}
		return engine.Value{Kind: engine.KindBlob, Blob: b}
	default:
		return engine.Value{Kind: engine.KindNull}
	}
}

func bindArgs(st ffi.Statement, s engine.Stmt) error {
	for i, v := range s.Args {
		if err := bindValue(st, i+1, v); err != nil {
			return err
		}
	}
	for name, v := range s.NamedArgs {
		pos := namedPosition(st, name)
		if pos <= 0 {
			return &engine.Error{Code: "SQL_INPUT_ERROR", Message: fmt.Sprintf("named argument %q not found in statement", name)}
		}
		if err := bindValue(st, pos, v); err != nil {
			return err
		}
	}
	return nil
}

func namedPosition(st ffi.Statement, name string) int {
	if strings.HasPrefix(name, ":") || strings.HasPrefix(name, "@") || strings.HasPrefix(name, "$") {
		if pos := ffi.StatementNamedPosition(st, name); pos > 0 {
			return pos
		}
		return 0
	}
	for _, prefix := range []string{":", "@", "$"} {
		if pos := ffi.StatementNamedPosition(st, prefix+name); pos > 0 {
			return pos
		}
	}
	return 0
}

func bindValue(st ffi.Statement, pos int, v engine.Value) error {
	var err error
	switch v.Kind {
	case engine.KindInt:
		err = ffi.StatementBindInt(st, pos, v.Int)
	case engine.KindFloat:
		err = ffi.StatementBindDouble(st, pos, v.Float)
	case engine.KindText:
		err = ffi.StatementBindText(st, pos, v.Text)
	case engine.KindBlob:
		err = ffi.StatementBindBlob(st, pos, v.Blob)
	default:
		err = ffi.StatementBindNull(st, pos)
	}
	if err != nil {
		return &engine.Error{Code: "SQL_INPUT_ERROR", Message: fmt.Sprintf("cannot bind parameter %d: %v", pos, err)}
	}
	return nil
}

func (c *conn) ExecuteSequence(ctx context.Context, sql string, check engine.SequenceCheck) (engine.ExecResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return engine.ExecResult{}, &engine.Error{Code: "SQLITE_MISUSE", Message: "connection is closed"}
	}
	var total engine.ExecResult
	rest := sql
	for {
		st, off, err := ffi.ConnectionPrepareFirst(c.h, rest)
		if err != nil {
			return total, mapError(err)
		}
		if st == nil {
			return total, nil
		}
		text := rest[:off]
		rest = rest[off:]
		if check != nil {
			reject, err := check(text)
			if err == nil && reject && !isReadonlyOrTxControl(text) {
				err = engine.ErrWriteRejected
			}
			if err != nil {
				release(st)
				return total, err
			}
		}
		res, err := c.run(ctx, st, false, nil)
		release(st)
		if err != nil {
			return total, err
		}
		total.RowsRead += res.RowsRead
		total.RowsWritten += res.RowsWritten
	}
}

func (c *conn) Describe(ctx context.Context, sql string) (engine.DescribeResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return engine.DescribeResult{}, &engine.Error{Code: "SQLITE_MISUSE", Message: "connection is closed"}
	}
	if err := ctx.Err(); err != nil {
		return engine.DescribeResult{}, &engine.Error{Code: "SQLITE_INTERRUPT", Message: "interrupted: " + err.Error()}
	}
	st, _, err := ffi.ConnectionPrepareFirst(c.h, sql)
	if err != nil {
		return engine.DescribeResult{}, mapError(err)
	}
	if st == nil {
		return engine.DescribeResult{}, &engine.Error{Code: "SQL_PARSE_ERROR", Message: "SQL string does not contain any statement"}
	}
	defer release(st)

	n := ffi.StatementParametersCount(st)
	params := make([]*string, n)
	for i := range params {
		if name := ffi.StatementParameterName(st, i+1); name != "" {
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
		Cols:       columns(st, ffi.StatementColumnCount(st)),
		IsExplain:  first == "EXPLAIN",
		IsReadonly: isReadonly(sql, words),
	}, nil
}

func isReadonly(sql string, words []string) bool {
	if len(words) == 0 {
		return false
	}
	switch words[0] {
	case "SELECT", "EXPLAIN":
		return true
	case "WITH":
		for _, w := range words[1:] {
			switch w {
			case "INSERT", "UPDATE", "DELETE", "REPLACE":
				return false
			}
		}
		return true
	case "PRAGMA":
		stripped := stripComments(sql)
		return !strings.ContainsAny(stripped, "=(")
	}
	return false
}

// stripComments removes SQL comments, leaving string literals untouched.
func stripComments(sql string) string {
	var b strings.Builder
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		switch {
		case ch == '\'' || ch == '"' || ch == '`':
			j := i + 1
			for j < len(sql) && sql[j] != ch {
				j++
			}
			end := min(j+1, len(sql))
			b.WriteString(sql[i:end])
			i = end - 1
		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
		case ch == '/' && i+1 < len(sql) && sql[i+1] == '*':
			end := strings.Index(sql[i+2:], "*/")
			if end < 0 {
				return b.String()
			}
			i += end + 3
			b.WriteByte(' ')
		default:
			b.WriteByte(ch)
		}
	}
	return b.String()
}

// sqlWords returns the upper-cased bare words of sql outside comments and
// string literals.
func sqlWords(sql string) []string {
	s := stripComments(sql)
	var words []string
	for i := 0; i < len(s); {
		ch := s[i]
		switch {
		case ch == '\'' || ch == '"' || ch == '`':
			j := i + 1
			for j < len(s) && s[j] != ch {
				j++
			}
			i = j + 1
		case isWordByte(ch):
			j := i
			for j < len(s) && isWordByte(s[j]) {
				j++
			}
			words = append(words, strings.ToUpper(s[i:j]))
			i = j
		default:
			i++
		}
	}
	return words
}

func isWordByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

type codeMapping struct {
	target  error
	code    string
	message string
}

var mappings = []codeMapping{
	{ffi.ErrBusy, "SQLITE_BUSY", "database is busy"},
	{ffi.ErrConstraint, "SQLITE_CONSTRAINT", "constraint failed"},
	{ffi.ErrReadOnly, "SQLITE_READONLY", "database is readonly"},
	{ffi.ErrDatabaseFull, "SQLITE_FULL", "database is full"},
	{ffi.ErrNotADb, "SQLITE_NOTADB", "not a database"},
	{ffi.ErrCorrupt, "SQLITE_CORRUPT", "database is corrupt"},
	{ffi.ErrMisuse, "SQLITE_MISUSE", "API misuse"},
	{ffi.ErrInterrupt, "SQLITE_INTERRUPT", "interrupted"},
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

// mapError converts an ffi error to *engine.Error.
func mapError(err error) error {
	if err == nil {
		return nil
	}
	var ee *engine.Error
	if errors.As(err, &ee) {
		return err
	}
	msg := err.Error()
	for _, m := range mappings {
		if !errors.Is(err, m.target) {
			continue
		}
		e := &engine.Error{Code: m.code, Message: nativeMessage(msg, m.target)}
		if m.code == "SQLITE_CONSTRAINT" {
			if m := constraintRe.FindStringSubmatch(msg); m != nil {
				e.ExtendedCode = constraintKinds[strings.ToUpper(m[1])]
			}
		}
		return e
	}
	native := nativeMessage(msg, ffi.ErrGeneric)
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

// nativeMessage strips the "turso: ...: " sentinel prefix added by the binding.
func nativeMessage(msg string, base error) string {
	if rest, ok := strings.CutPrefix(msg, base.Error()+": "); ok {
		return rest
	}
	return msg
}
