package hrana

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/policy"
)

const defaultMaxResponseBytes = 10 << 20

type StreamOptions struct {
	ReadOnly bool
	// MaxResponseBytes caps the estimated encoded size of the rows
	// accumulated between calls to ResetBudget (execute and batch requests
	// draw from one stream-held budget; the HTTP handler resets it at the
	// start of every pipeline request). Cursor is not capped. Zero means 10 MiB.
	MaxResponseBytes int
}

// Stream is the state of one Hrana stream: a connection and its stored SQL.
// It is not safe for concurrent use.
type Stream struct {
	conn      engine.Conn
	opts      StreamOptions
	storedSQL map[int32]string
	budget    int
}

// ResetBudget restores the response budget to MaxResponseBytes.
func (s *Stream) ResetBudget() { s.budget = s.opts.MaxResponseBytes }

type discardSink struct{}

func (discardSink) Begin([]engine.Col) error { return nil }
func (discardSink) Row([]engine.Value) error { return nil }

func NewStream(conn engine.Conn, o StreamOptions) (*Stream, error) {
	if o.MaxResponseBytes <= 0 {
		o.MaxResponseBytes = defaultMaxResponseBytes
	}
	if o.ReadOnly {
		// Executed directly: the policy blocks query_only assignments from clients.
		_, err := conn.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA query_only = 1"}, discardSink{})
		if err != nil {
			return nil, fmt.Errorf("enable read-only mode: %w", err)
		}
	}
	return &Stream{conn: conn, opts: o, storedSQL: map[int32]string{}, budget: o.MaxResponseBytes}, nil
}

func (s *Stream) HasState() bool {
	return !s.conn.IsAutocommit() || len(s.storedSQL) > 0
}

func (s *Stream) Close() error { return s.conn.Close() }

func toError(err error) *Error {
	var ee *engine.Error
	if errors.As(err, &ee) {
		return &Error{Message: ee.Message, Code: ee.Code, ExtendedCode: ee.ExtendedCode}
	}
	return &Error{Message: err.Error(), Code: "SQLITE_UNKNOWN"}
}

func inputError(format string, args ...any) *Error {
	return &Error{Message: fmt.Sprintf(format, args...), Code: "SQL_INPUT_ERROR"}
}

func (s *Stream) resolveSQL(sql *string, id *int32) (string, *Error) {
	switch {
	case sql != nil && id != nil:
		return "", inputError("both sql and sql_id are set")
	case sql != nil:
		return *sql, nil
	case id != nil:
		text, ok := s.storedSQL[*id]
		if !ok {
			return "", inputError("sql_id %d is not stored", *id)
		}
		return text, nil
	}
	return "", inputError("one of sql and sql_id is required")
}

func (s *Stream) Handle(ctx context.Context, req StreamRequest) StreamResult {
	resp, herr := s.handle(ctx, req)
	if herr != nil {
		return StreamResult{Type: "error", Error: herr}
	}
	return StreamResult{Type: "ok", Response: resp}
}

func (s *Stream) handle(ctx context.Context, req StreamRequest) (*StreamResponse, *Error) {
	switch req.Type {
	case "close":
		return &StreamResponse{Type: "close"}, nil
	case "execute":
		res, herr := s.execStmt(ctx, *req.Stmt)
		if herr != nil {
			return nil, herr
		}
		return &StreamResponse{Type: "execute", Result: res}, nil
	case "batch":
		return &StreamResponse{Type: "batch", Result: s.execBatch(ctx, *req.Batch)}, nil
	case "sequence":
		sql, herr := s.resolveSQL(req.SQL, req.SQLID)
		if herr != nil {
			return nil, herr
		}
		err := s.conn.ExecuteSequence(ctx, sql, func(stmt string) error {
			return policy.Check(stmt, s.opts.ReadOnly)
		})
		if err != nil {
			return nil, toError(err)
		}
		return &StreamResponse{Type: "sequence"}, nil
	case "describe":
		sql, herr := s.resolveSQL(req.SQL, req.SQLID)
		if herr != nil {
			return nil, herr
		}
		if err := policy.Check(sql, s.opts.ReadOnly); err != nil {
			return nil, toError(err)
		}
		d, err := s.conn.Describe(ctx, sql)
		if err != nil {
			return nil, toError(err)
		}
		out := DescribeResult{IsExplain: d.IsExplain, IsReadonly: d.IsReadonly}
		for _, p := range d.Params {
			out.Params = append(out.Params, DescribeParam{Name: p})
		}
		for _, c := range d.Cols {
			out.Cols = append(out.Cols, DescribeCol{Name: c.Name, Decltype: c.Decltype})
		}
		return &StreamResponse{Type: "describe", Result: out}, nil
	case "store_sql":
		if _, exists := s.storedSQL[*req.SQLID]; exists {
			return nil, inputError("sql_id %d is already stored", *req.SQLID)
		}
		s.storedSQL[*req.SQLID] = *req.SQL
		return &StreamResponse{Type: "store_sql"}, nil
	case "close_sql":
		delete(s.storedSQL, *req.SQLID)
		return &StreamResponse{Type: "close_sql"}, nil
	case "get_autocommit":
		ac := s.conn.IsAutocommit()
		return &StreamResponse{Type: "get_autocommit", IsAutocommit: &ac}, nil
	}
	return nil, inputError("unknown request type %q", req.Type)
}

// prepare resolves, converts and policy-checks a statement.
func (s *Stream) prepare(st Stmt) (engine.Stmt, *Error) {
	sql, herr := s.resolveSQL(st.SQL, st.SQLID)
	if herr != nil {
		return engine.Stmt{}, herr
	}
	if err := policy.Check(sql, s.opts.ReadOnly); err != nil {
		return engine.Stmt{}, toError(err)
	}
	es, err := StmtToEngine(st, sql)
	if err != nil {
		return engine.Stmt{}, inputError("%v", err)
	}
	return es, nil
}

// estimateSize approximates the JSON-encoded size of a row: the fixed
// {"type":...,"value":...} wrapper per value, the payload as encoded (integers
// as decimal strings, blobs as base64, text with JSON escaping: <, > and & as
// 6 bytes, quote and backslash as 2, control characters as 6) and separators.
func estimateSize(row []engine.Value) int {
	n := 2 + len(row)
	for _, v := range row {
		switch v.Kind {
		case engine.KindInt:
			n += 29 + len(strconv.FormatInt(v.Int, 10))
		case engine.KindFloat:
			n += 26 + 24
		case engine.KindText:
			n += 26 + len(v.Text)
			for i := 0; i < len(v.Text); i++ {
				switch c := v.Text[i]; {
				case c == '<' || c == '>' || c == '&' || c < 0x20:
					n += 5
				case c == '"' || c == '\\':
					n++
				}
			}
		case engine.KindBlob:
			n += 27 + (len(v.Blob)+2)/3*4
		default:
			n += 15
		}
	}
	return n
}

func colsFromEngine(cols []engine.Col) []Col {
	out := make([]Col, len(cols))
	for i, c := range cols {
		out[i] = Col{Name: c.Name, Decltype: c.Decltype}
	}
	return out
}

func lastInsertID(r engine.ExecResult) *string {
	if r.LastInsertRowID == nil {
		return nil
	}
	s := strconv.FormatInt(*r.LastInsertRowID, 10)
	return &s
}

// collectSink accumulates rows, drawing from a shared byte budget. After the
// budget is exhausted it stops collecting but lets the statement run to
// completion.
type collectSink struct {
	cols     []Col
	rows     [][]Value
	budget   *int
	exceeded bool
}

func (c *collectSink) Begin(cols []engine.Col) error {
	c.cols = colsFromEngine(cols)
	return nil
}

func (c *collectSink) Row(row []engine.Value) error {
	if c.exceeded {
		return nil
	}
	*c.budget -= estimateSize(row)
	if *c.budget < 0 {
		c.exceeded = true
		c.rows = nil
		return nil
	}
	out := make([]Value, len(row))
	for i, v := range row {
		out[i] = ValueFromEngine(v)
	}
	c.rows = append(c.rows, out)
	return nil
}

func (s *Stream) execStmt(ctx context.Context, st Stmt) (*StmtResult, *Error) {
	es, herr := s.prepare(st)
	if herr != nil {
		return nil, herr
	}
	sink := &collectSink{budget: &s.budget}
	start := nowFunc()
	res, err := s.conn.Execute(ctx, es, sink)
	elapsed := nowFunc().Sub(start)
	if err != nil {
		return nil, toError(err)
	}
	if sink.exceeded {
		return nil, &Error{
			Code: "RESPONSE_TOO_LARGE",
			Message: fmt.Sprintf("result exceeds %d bytes; use the cursor endpoint. "+
				"The statement ran to completion and any changes were applied", s.opts.MaxResponseBytes),
		}
	}
	return &StmtResult{
		Cols:             sink.cols,
		Rows:             sink.rows,
		AffectedRowCount: res.AffectedRowCount,
		LastInsertRowID:  lastInsertID(res),
		RowsRead:         0,
		RowsWritten:      0,
		QueryDurationMs:  float64(elapsed.Microseconds()) / 1000,
	}, nil
}
