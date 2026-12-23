package hrana

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

var nowFunc = time.Now

// evalCond reports whether a step's condition holds. results[i] and errs[i]
// describe steps already processed; a skipped step has neither.
func (s *Stream) evalCond(c *BatchCond, cur int, results []*StmtResult, errs []*Error) (bool, error) {
	if c == nil {
		return true, nil
	}
	switch c.Type {
	case "ok", "error":
		if c.Step == nil || int(*c.Step) >= cur {
			return false, fmt.Errorf("%s condition refers to step that has not run", c.Type)
		}
		if c.Type == "ok" {
			return results[*c.Step] != nil, nil
		}
		return errs[*c.Step] != nil, nil
	case "not":
		v, err := s.evalCond(c.Cond, cur, results, errs)
		return !v, err
	case "and", "or":
		want := c.Type == "or"
		for i := range c.Conds {
			v, err := s.evalCond(&c.Conds[i], cur, results, errs)
			if err != nil {
				return false, err
			}
			if v == want {
				return want, nil
			}
		}
		return !want, nil
	case "is_autocommit":
		return s.conn.IsAutocommit(), nil
	}
	return false, fmt.Errorf("unknown condition type %q", engine.ClipIdent(c.Type))
}

func (s *Stream) execBatch(ctx context.Context, b Batch) BatchResult {
	n := len(b.Steps)
	out := BatchResult{StepResults: make([]*StmtResult, n), StepErrors: make([]*Error, n)}
	for i, step := range b.Steps {
		ok, err := s.evalCond(step.Condition, i, out.StepResults, out.StepErrors)
		if err != nil {
			out.StepErrors[i] = s.fitError(inputError("%v", err))
			continue
		}
		if !ok {
			continue
		}
		res, herr := s.execStmt(ctx, step.Stmt)
		out.StepResults[i], out.StepErrors[i] = res, s.fitError(herr)
	}
	return out
}

// cursorSink streams rows to emit as cursor entries. Column names are
// charged to the stream budget and rows are not. When the columns do not
// fit, or a row's estimated encoded size exceeds maxRow, the sink emits
// nothing more for the statement, which still runs to completion, and
// Cursor then reports RESPONSE_TOO_LARGE for the step.
type cursorSink struct {
	s            *Stream
	step         uint32
	emit         func(CursorEntry) error
	maxRow       int
	begun        bool
	exceeded     bool
	colsTooLarge bool
	emitErr      error
}

func (c *cursorSink) begin(cols []Col) error {
	c.begun = true
	step := c.step
	return c.emit(CursorEntry{Type: "step_begin", Step: &step, Cols: cols})
}

func (c *cursorSink) Begin(cols []engine.Col) error {
	hc := colsFromEngine(cols)
	if !c.s.charge(colsSize(hc)) {
		c.exceeded, c.colsTooLarge = true, true
		return nil
	}
	if err := c.begin(hc); err != nil {
		c.emitErr = err
		return err
	}
	return nil
}

func (c *cursorSink) PeekRow(hdr []engine.ValueHeader) bool {
	if !c.exceeded && minSize(hdr) > c.maxRow {
		c.exceeded = true
	}
	return !c.exceeded && c.emitErr == nil
}

func (c *cursorSink) Row(row []engine.Value) error {
	if c.exceeded {
		return nil
	}
	if estimateSize(row) > c.maxRow {
		c.exceeded = true
		return nil
	}
	out := make([]Value, len(row))
	for i, v := range row {
		out[i] = ValueFromEngine(v)
	}
	if err := c.emit(CursorEntry{Type: "row", Row: out}); err != nil {
		c.emitErr = err
		return err
	}
	return nil
}

// errRequestTimedOut ends a cursor whose request deadline has passed, after
// the step_error that reports it.
var errRequestTimedOut = errors.New("hrana: request timed out")

// Cursor executes the batch, emitting step_begin, row, step_end and
// step_error entries. It does not emit the final replication_index entry.
// It returns an error when emit fails, and errRequestTimedOut after the
// step_error of the first step stopped by the request deadline. A row larger
// than MaxResponseBytes ends its step with a RESPONSE_TOO_LARGE step_error
// after the statement runs to completion; the stream stays usable.
func (s *Stream) Cursor(ctx context.Context, b Batch, emit func(CursorEntry) error) error {
	n := len(b.Steps)
	results := make([]*StmtResult, n)
	errs := make([]*Error, n)
	stepErr := func(i int, herr *Error) error {
		herr = s.fitError(herr)
		errs[i] = herr
		step := uint32(i)
		if err := emit(CursorEntry{Type: "step_error", Step: &step, Error: herr}); err != nil {
			return err
		}
		if isRequestTimeout(herr) {
			return errRequestTimedOut
		}
		return nil
	}
	for i, step := range b.Steps {
		ok, err := s.evalCond(step.Condition, i, results, errs)
		if err != nil {
			if e := stepErr(i, inputError("%v", err)); e != nil {
				return e
			}
			continue
		}
		if !ok {
			continue
		}
		stepCtx, herr := s.stepContext(ctx, step.Stmt)
		var es engine.Stmt
		if herr == nil {
			es, herr = s.prepare(stepCtx, step.Stmt)
		}
		if herr != nil {
			if e := stepErr(i, herr); e != nil {
				return e
			}
			continue
		}
		sink := &cursorSink{s: s, step: uint32(i), emit: emit, maxRow: s.opts.MaxResponseBytes}
		sctx, cancel, convert := s.stmtContext(stepCtx)
		res, err := s.conn.Execute(sctx, es, sink)
		cancel()
		s.record(res)
		if sink.emitErr != nil {
			return sink.emitErr
		}
		if err == nil && sink.exceeded {
			herr := &Error{
				Code:    codeResponseTooLarge,
				Message: fmt.Sprintf("a row exceeds %d bytes", s.opts.MaxResponseBytes) + ranToCompletion,
			}
			if sink.colsTooLarge {
				herr = s.responseTooLarge()
				herr.Message += ranToCompletion
			}
			if e := stepErr(i, herr); e != nil {
				return e
			}
			continue
		}
		if err != nil {
			if e := stepErr(i, convert(err)); e != nil {
				return e
			}
			continue
		}
		if !sink.begun {
			if e := sink.begin(nil); e != nil {
				return e
			}
		}
		results[i] = &StmtResult{}
		cnt := res.AffectedRowCount
		if e := emit(CursorEntry{Type: "step_end", AffectedRowCount: &cnt, LastInsertRowID: lastInsertID(res)}); e != nil {
			return e
		}
	}
	return nil
}
