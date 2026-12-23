// Package hrana defines the Hrana 3 protocol types (JSON over HTTP).
package hrana

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

type Error struct {
	Message      string `json:"message"`
	Code         string `json:"code"`
	ExtendedCode string `json:"extended_code,omitempty"`
}

type PipelineReqBody struct {
	Baton    *string         `json:"baton"`
	Requests []StreamRequest `json:"requests"`
}

func (r PipelineRespBody) MarshalJSON() ([]byte, error) {
	type plain PipelineRespBody
	if r.Results == nil {
		r.Results = []StreamResult{}
	}
	return json.Marshal(plain(r))
}

type PipelineRespBody struct {
	Baton   *string        `json:"baton"`
	BaseURL *string        `json:"base_url"`
	Results []StreamResult `json:"results"`
}

// StreamRequest is the union of all stream requests, discriminated by Type.
// Only the fields relevant to Type are set.
type StreamRequest struct {
	Type  string  `json:"type"`
	Stmt  *Stmt   `json:"stmt,omitempty"`
	Batch *Batch  `json:"batch,omitempty"`
	SQL   *string `json:"sql,omitempty"`
	SQLID *int32  `json:"sql_id,omitempty"`
}

func (r *StreamRequest) UnmarshalJSON(data []byte) error {
	type plain StreamRequest
	var p plain
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	switch p.Type {
	case "close", "get_autocommit":
	case "execute":
		if p.Stmt == nil {
			return errors.New("execute request requires stmt")
		}
	case "batch":
		if p.Batch == nil {
			return errors.New("batch request requires batch")
		}
	case "sequence", "describe":
		if (p.SQL == nil) == (p.SQLID == nil) {
			return fmt.Errorf("%s request requires exactly one of sql and sql_id", p.Type)
		}
	case "store_sql":
		if p.SQL == nil || p.SQLID == nil {
			return errors.New("store_sql request requires sql and sql_id")
		}
	case "close_sql":
		if p.SQLID == nil {
			return errors.New("close_sql request requires sql_id")
		}
	default:
		return fmt.Errorf("unknown request type %q", engine.ClipIdent(p.Type))
	}
	*r = StreamRequest(p)
	return nil
}

type StreamResult struct {
	Type     string          `json:"type"`
	Response *StreamResponse `json:"response,omitempty"`
	Error    *Error          `json:"error,omitempty"`
}

// StreamResponse is the response to a StreamRequest. Result holds a
// StmtResult, BatchResult or DescribeResult for execute, batch and describe.
type StreamResponse struct {
	Type         string `json:"type"`
	Result       any    `json:"result,omitempty"`
	IsAutocommit *bool  `json:"is_autocommit,omitempty"`
}

type Stmt struct {
	SQL       *string    `json:"sql,omitempty"`
	SQLID     *int32     `json:"sql_id,omitempty"`
	Args      []Value    `json:"args,omitempty"`
	NamedArgs []NamedArg `json:"named_args,omitempty"`
	WantRows  *bool      `json:"want_rows,omitempty"`
}

type NamedArg struct {
	Name  string `json:"name"`
	Value Value  `json:"value"`
}

type Col struct {
	Name     string  `json:"name"`
	Decltype *string `json:"decltype"`
}

type StmtResult struct {
	Cols             []Col     `json:"cols"`
	Rows             [][]Value `json:"rows"`
	AffectedRowCount uint64    `json:"affected_row_count"`
	LastInsertRowID  *string   `json:"last_insert_rowid"`
	RowsRead         uint64    `json:"rows_read"`
	RowsWritten      uint64    `json:"rows_written"`
	QueryDurationMs  float64   `json:"query_duration_ms"`
}

func (r StmtResult) MarshalJSON() ([]byte, error) {
	type plain StmtResult
	if r.Cols == nil {
		r.Cols = []Col{}
	}
	rows := make([][]Value, len(r.Rows))
	for i, row := range r.Rows {
		if row == nil {
			row = []Value{}
		}
		rows[i] = row
	}
	r.Rows = rows
	return json.Marshal(plain(r))
}

type Batch struct {
	Steps []BatchStep `json:"steps"`
}

type BatchStep struct {
	Condition *BatchCond `json:"condition,omitempty"`
	Stmt      Stmt       `json:"stmt"`
}

// BatchCond is a batch step condition, discriminated by Type.
type BatchCond struct {
	Type  string      `json:"type"`
	Step  *uint32     `json:"step,omitempty"`
	Cond  *BatchCond  `json:"cond,omitempty"`
	Conds []BatchCond `json:"conds,omitempty"`
}

func (c *BatchCond) UnmarshalJSON(data []byte) error {
	type plain BatchCond
	var p plain
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	switch p.Type {
	case "ok", "error":
		if p.Step == nil {
			return fmt.Errorf("%s condition requires step", p.Type)
		}
	case "not":
		if p.Cond == nil {
			return errors.New("not condition requires cond")
		}
	case "and", "or":
		if p.Conds == nil {
			return fmt.Errorf("%s condition requires conds", p.Type)
		}
	case "is_autocommit":
	default:
		return fmt.Errorf("unknown condition type %q", engine.ClipIdent(p.Type))
	}
	*c = BatchCond(p)
	return nil
}

type BatchResult struct {
	StepResults []*StmtResult `json:"step_results"`
	StepErrors  []*Error      `json:"step_errors"`
}

func (r BatchResult) MarshalJSON() ([]byte, error) {
	type plain BatchResult
	if r.StepResults == nil {
		r.StepResults = []*StmtResult{}
	}
	if r.StepErrors == nil {
		r.StepErrors = []*Error{}
	}
	return json.Marshal(plain(r))
}

type CursorReqBody struct {
	Baton *string `json:"baton"`
	Batch Batch   `json:"batch"`
}

type CursorRespBody struct {
	Baton   *string `json:"baton"`
	BaseURL *string `json:"base_url"`
}

// CursorEntry is one line of a cursor stream, discriminated by Type:
// step_begin (Step, Cols), step_end (AffectedRowCount, LastInsertRowID),
// step_error (Step, Error), row (Row), error (Error), replication_index
// (no fields; final line of a successful cursor).
type CursorEntry struct {
	Type             string
	Step             *uint32
	Cols             []Col
	AffectedRowCount *uint64
	LastInsertRowID  *string
	Row              []Value
	Error            *Error
}

func (e CursorEntry) MarshalJSON() ([]byte, error) {
	switch e.Type {
	case "step_begin":
		if e.Step == nil {
			return nil, errors.New("step_begin entry requires step")
		}
		cols := e.Cols
		if cols == nil {
			cols = []Col{}
		}
		return json.Marshal(struct {
			Type string  `json:"type"`
			Step *uint32 `json:"step"`
			Cols []Col   `json:"cols"`
		}{e.Type, e.Step, cols})
	case "step_end":
		var n uint64
		if e.AffectedRowCount != nil {
			n = *e.AffectedRowCount
		}
		return json.Marshal(struct {
			Type             string  `json:"type"`
			AffectedRowCount uint64  `json:"affected_row_count"`
			LastInsertRowID  *string `json:"last_insert_rowid"`
		}{e.Type, n, e.LastInsertRowID})
	case "row":
		row := e.Row
		if row == nil {
			row = []Value{}
		}
		return json.Marshal(struct {
			Type string  `json:"type"`
			Row  []Value `json:"row"`
		}{e.Type, row})
	case "step_error":
		if e.Step == nil {
			return nil, errors.New("step_error entry requires step")
		}
		return json.Marshal(struct {
			Type  string  `json:"type"`
			Step  *uint32 `json:"step"`
			Error *Error  `json:"error"`
		}{e.Type, e.Step, e.Error})
	case "replication_index":
		return []byte(`{"type":"replication_index","replication_index":null}`), nil
	case "error":
		return json.Marshal(struct {
			Type  string `json:"type"`
			Error *Error `json:"error"`
		}{e.Type, e.Error})
	}
	return nil, fmt.Errorf("unknown cursor entry type %q", e.Type)
}

type DescribeParam struct {
	Name *string `json:"name"`
}

type DescribeCol struct {
	Name     string  `json:"name"`
	Decltype *string `json:"decltype"`
}

type DescribeResult struct {
	Params     []DescribeParam `json:"params"`
	Cols       []DescribeCol   `json:"cols"`
	IsExplain  bool            `json:"is_explain"`
	IsReadonly bool            `json:"is_readonly"`
}

func (r DescribeResult) MarshalJSON() ([]byte, error) {
	type plain DescribeResult
	if r.Params == nil {
		r.Params = []DescribeParam{}
	}
	if r.Cols == nil {
		r.Cols = []DescribeCol{}
	}
	return json.Marshal(plain(r))
}
