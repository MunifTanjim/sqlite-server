package hrana

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

func decodeValue(t *testing.T, s string) (Value, error) {
	t.Helper()
	var v Value
	err := json.Unmarshal([]byte(s), &v)
	return v, err
}

func TestValuesRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		json string
		want engine.Value
	}{
		{"int", `{"type":"integer","value":"9223372036854775807"}`, engine.Value{Kind: engine.KindInt, Int: 9223372036854775807}},
		{"negint", `{"type":"integer","value":"-9223372036854775808"}`, engine.Value{Kind: engine.KindInt, Int: -9223372036854775808}},
		{"float", `{"type":"float","value":1.5}`, engine.Value{Kind: engine.KindFloat, Float: 1.5}},
		{"text", `{"type":"text","value":"héllo"}`, engine.Value{Kind: engine.KindText, Text: "héllo"}},
		{"blob", `{"type":"blob","base64":"AP8="}`, engine.Value{Kind: engine.KindBlob, Blob: []byte{0, 255}}},
		{"null", `{"type":"null"}`, engine.Value{Kind: engine.KindNull}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v, err := decodeValue(t, c.json)
			if err != nil {
				t.Fatal(err)
			}
			ev, err := ValueToEngine(v)
			if err != nil {
				t.Fatal(err)
			}
			if ev.Kind != c.want.Kind || ev.Int != c.want.Int || ev.Float != c.want.Float ||
				ev.Text != c.want.Text || !bytes.Equal(ev.Blob, c.want.Blob) {
				t.Fatalf("got %+v want %+v", ev, c.want)
			}
			out, err := json.Marshal(ValueFromEngine(ev))
			if err != nil {
				t.Fatal(err)
			}
			if string(out) != c.json {
				t.Fatalf("got %s want %s", out, c.json)
			}
		})
	}
}

func TestValuesInvalid(t *testing.T) {
	for _, s := range []string{
		`{"type":"integer","value":"12a"}`,
		`{"type":"integer","value":"9223372036854775808"}`,
		`{"type":"integer"}`,
		`{"type":"blob","base64":"!!!"}`,
		`{"type":"float","value":"x"}`,
		`{"type":"text"}`,
		`{"type":"bogus"}`,
		`{}`,
		`{"type":"text","value":null}`,
		`{"type":"float","value":null}`,
		`{"type":"integer","value":null}`,
		`{"type":"blob","base64":null}`,
	} {
		v, err := decodeValue(t, s)
		if err == nil {
			_, err = ValueToEngine(v)
		}
		if err == nil {
			t.Errorf("%s: expected error", s)
		}
	}
}

func TestValuesBlobUnpaddedAccepted(t *testing.T) {
	v, err := decodeValue(t, `{"type":"blob","base64":"AP8"}`)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := ValueToEngine(v)
	if err != nil || !bytes.Equal(ev.Blob, []byte{0, 255}) {
		t.Fatalf("got %+v, %v", ev, err)
	}
}

func TestValuesStmtWantRowsDefault(t *testing.T) {
	var s Stmt
	if err := json.Unmarshal([]byte(`{"sql":"select 1"}`), &s); err != nil {
		t.Fatal(err)
	}
	es, err := StmtToEngine(s, "")
	if err != nil {
		t.Fatal(err)
	}
	if !es.WantRows || es.SQL != "select 1" {
		t.Fatalf("got %+v", es)
	}

	if err := json.Unmarshal([]byte(`{"sql":"select 1","want_rows":false}`), &s); err != nil {
		t.Fatal(err)
	}
	es, _ = StmtToEngine(s, "")
	if es.WantRows {
		t.Fatal("want_rows false ignored")
	}
}

func TestValuesStmtArgs(t *testing.T) {
	var s Stmt
	js := `{"sql":"select ?, :a","args":[{"type":"integer","value":"1"}],"named_args":[{"name":":a","value":{"type":"text","value":"x"}}]}`
	if err := json.Unmarshal([]byte(js), &s); err != nil {
		t.Fatal(err)
	}
	es, err := StmtToEngine(s, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(es.Args) != 1 || es.Args[0].Int != 1 || es.NamedArgs[":a"].Text != "x" {
		t.Fatalf("got %+v", es)
	}

	s.Args = []Value{{Type: "integer", Integer: "zz"}}
	if _, err := StmtToEngine(s, ""); err == nil {
		t.Fatal("expected bad arg error")
	}
}

func TestValuesStmtSQLSource(t *testing.T) {
	var s Stmt
	_ = json.Unmarshal([]byte(`{"sql":"a","sql_id":1}`), &s)
	if _, err := StmtToEngine(s, "a"); err == nil {
		t.Fatal("both sql and sql_id should error")
	}
	s = Stmt{}
	_ = json.Unmarshal([]byte(`{}`), &s)
	if _, err := StmtToEngine(s, ""); err == nil {
		t.Fatal("neither should error")
	}
	s = Stmt{}
	_ = json.Unmarshal([]byte(`{"sql_id":3}`), &s)
	es, err := StmtToEngine(s, "select 2")
	if err != nil || es.SQL != "select 2" {
		t.Fatalf("got %+v, %v", es, err)
	}
}

func TestValuesStreamRequest(t *testing.T) {
	good := []string{
		`{"type":"close"}`,
		`{"type":"execute","stmt":{"sql":"select 1"}}`,
		`{"type":"batch","batch":{"steps":[{"stmt":{"sql":"select 1"}}]}}`,
		`{"type":"sequence","sql":"select 1"}`,
		`{"type":"describe","sql_id":1}`,
		`{"type":"store_sql","sql_id":1,"sql":"select 1"}`,
		`{"type":"close_sql","sql_id":1}`,
		`{"type":"get_autocommit"}`,
	}
	for _, s := range good {
		var r StreamRequest
		if err := json.Unmarshal([]byte(s), &r); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
	bad := []string{
		`{"type":"bogus"}`,
		`{}`,
		`{"type":"execute"}`,
		`{"type":"batch"}`,
		`{"type":"store_sql","sql":"x"}`,
		`{"type":"close_sql"}`,
		`{"type":"sequence"}`,
		`{"type":"describe","sql":"a","sql_id":1}`,
	}
	for _, s := range bad {
		var r StreamRequest
		if err := json.Unmarshal([]byte(s), &r); err == nil {
			t.Errorf("%s: expected error", s)
		}
	}

	var r StreamRequest
	_ = json.Unmarshal([]byte(`{"type":"execute","stmt":{"sql":"select 1"}}`), &r)
	if r.Type != "execute" || r.Stmt == nil {
		t.Fatalf("got %+v", r)
	}
}

func TestValuesBatchCond(t *testing.T) {
	var b Batch
	js := `{"steps":[{"stmt":{"sql":"x"},"condition":{"type":"and","conds":[{"type":"ok","step":0},{"type":"not","cond":{"type":"is_autocommit"}}]}}]}`
	if err := json.Unmarshal([]byte(js), &b); err != nil {
		t.Fatal(err)
	}
	if b.Steps[0].Condition == nil || len(b.Steps[0].Condition.Conds) != 2 {
		t.Fatalf("got %+v", b)
	}
	for _, s := range []string{
		`{"type":"ok"}`, `{"type":"not"}`, `{"type":"and"}`, `{"type":"nope"}`,
	} {
		var c BatchCond
		if err := json.Unmarshal([]byte(s), &c); err == nil {
			t.Errorf("%s: expected error", s)
		}
	}
}

func TestValuesStmtResultShape(t *testing.T) {
	out, err := json.Marshal(StmtResult{})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"cols":[],"rows":[],"affected_row_count":0,"last_insert_rowid":null,"rows_read":0,"rows_written":0,"query_duration_ms":0}`
	if string(out) != want {
		t.Fatalf("got %s", out)
	}
	id := "42"
	out, _ = json.Marshal(StmtResult{LastInsertRowID: &id})
	if !strings.Contains(string(out), `"last_insert_rowid":"42"`) {
		t.Fatalf("got %s", out)
	}
}

func TestValuesCursorEntryAndError(t *testing.T) {
	step := uint32(1)
	n := uint64(2)
	cases := []struct {
		e    CursorEntry
		want string
	}{
		{CursorEntry{Type: "step_begin", Step: &step, Cols: []Col{{Name: "a"}}}, `{"type":"step_begin","step":1,"cols":[{"name":"a","decltype":null}]}`},
		{CursorEntry{Type: "step_end", AffectedRowCount: &n}, `{"type":"step_end","affected_row_count":2,"last_insert_rowid":null}`},
		{CursorEntry{Type: "row", Row: []Value{{Type: "null"}}}, `{"type":"row","row":[{"type":"null"}]}`},
		{CursorEntry{Type: "step_error", Step: &step, Error: &Error{Message: "m", Code: "C"}}, `{"type":"step_error","step":1,"error":{"message":"m","code":"C"}}`},
		{CursorEntry{Type: "replication_index"}, `{"type":"replication_index","replication_index":null}`},
		{CursorEntry{Type: "error", Error: &Error{Message: "m", Code: "C", ExtendedCode: "E"}}, `{"type":"error","error":{"message":"m","code":"C","extended_code":"E"}}`},
	}
	for _, c := range cases {
		out, err := json.Marshal(c.e)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != c.want {
			t.Errorf("got %s want %s", out, c.want)
		}
	}
}

func TestValuesNoNullArrays(t *testing.T) {
	cases := []struct {
		name string
		v    any
		want string
	}{
		{"pipeline", PipelineRespBody{}, `{"baton":null,"base_url":null,"results":[]}`},
		{"batch", BatchResult{}, `{"step_results":[],"step_errors":[]}`},
		{"batch skipped", BatchResult{StepResults: []*StmtResult{nil}, StepErrors: []*Error{nil}}, `{"step_results":[null],"step_errors":[null]}`},
		{"nil row", StmtResult{Rows: [][]Value{nil}}, `{"cols":[],"rows":[[]],"affected_row_count":0,"last_insert_rowid":null,"rows_read":0,"rows_written":0,"query_duration_ms":0}`},
	}
	for _, c := range cases {
		out, err := json.Marshal(c.v)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != c.want {
			t.Errorf("%s: got %s want %s", c.name, out, c.want)
		}
	}
}

func TestValuesCursorEntryNilStep(t *testing.T) {
	for _, typ := range []string{"step_begin", "step_error"} {
		if _, err := json.Marshal(CursorEntry{Type: typ}); err == nil {
			t.Errorf("%s with nil step: expected error", typ)
		}
	}
}

func TestErrorsClipClientStrings(t *testing.T) {
	long := strings.Repeat("x", 100000)
	errs := []error{}
	_, err := ValueToEngine(Value{Type: "integer", Integer: long})
	errs = append(errs, err)
	_, err = ValueToEngine(Value{Type: long})
	errs = append(errs, err)
	_, err = StmtToEngine(Stmt{SQL: sp("SELECT 1"), NamedArgs: []NamedArg{{Name: long, Value: Value{Type: long}}}}, "")
	errs = append(errs, err)
	var v Value
	errs = append(errs, json.Unmarshal([]byte(`{"type":"`+long+`"}`), &v))
	errs = append(errs, json.Unmarshal([]byte(`{"type":"integer","value":"`+long+`"}`), &v))
	var r StreamRequest
	errs = append(errs, json.Unmarshal([]byte(`{"type":"`+long+`"}`), &r))
	var c BatchCond
	errs = append(errs, json.Unmarshal([]byte(`{"type":"`+long+`"}`), &c))
	for i, err := range errs {
		if err == nil || len(err.Error()) > 1000 {
			t.Errorf("error %d: nil or longer than 1000 bytes", i)
		}
	}
	s := newTestStream(t, StreamOptions{})
	res := s.Handle(context.Background(), StreamRequest{Type: long})
	if res.Error == nil || len(res.Error.Message) > 1000 {
		t.Fatal("unknown request type: no error or a long one")
	}
	cond := &BatchCond{Type: long}
	br := mustOK(t, s.Handle(context.Background(), batchReq(BatchStep{Condition: cond, Stmt: stmt("SELECT 1")}))).Result.(BatchResult)
	if e := br.StepErrors[0]; e == nil || len(e.Message) > 1000 {
		t.Fatal("unknown condition type: no error or a long one")
	}
}
