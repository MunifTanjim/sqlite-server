package hrana

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

// Value is the wire form of a SQL value. Only the field matching Type is used.
type Value struct {
	Type    string
	Integer string
	Float   float64
	Text    string
	Base64  string
}

type valueWire struct {
	Type   string          `json:"type"`
	Value  json.RawMessage `json:"value,omitempty"`
	Base64 *string         `json:"base64,omitempty"`
}

func (v *Value) UnmarshalJSON(data []byte) error {
	var w valueWire
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*v = Value{Type: w.Type}
	switch w.Type {
	case "integer", "float", "text":
		if len(w.Value) == 0 || string(w.Value) == "null" {
			return fmt.Errorf("%s value must not be null", w.Type)
		}
	}
	switch w.Type {
	case "null":
	case "integer":
		if err := json.Unmarshal(w.Value, &v.Integer); err != nil {
			return errors.New("integer value must be a string")
		}
		if _, err := strconv.ParseInt(v.Integer, 10, 64); err != nil {
			return fmt.Errorf("invalid integer value %q", engine.ClipIdent(v.Integer))
		}
	case "float":
		if err := json.Unmarshal(w.Value, &v.Float); err != nil {
			return errors.New("float value must be a number")
		}
	case "text":
		if err := json.Unmarshal(w.Value, &v.Text); err != nil {
			return errors.New("text value must be a string")
		}
	case "blob":
		if w.Base64 == nil {
			return errors.New("blob value requires base64")
		}
		v.Base64 = *w.Base64
		if _, err := decodeBase64(v.Base64); err != nil {
			return fmt.Errorf("invalid base64: %w", err)
		}
	default:
		return fmt.Errorf("unknown value type %q", engine.ClipIdent(w.Type))
	}
	return nil
}

func (v Value) MarshalJSON() ([]byte, error) {
	switch v.Type {
	case "null":
		return []byte(`{"type":"null"}`), nil
	case "integer":
		return json.Marshal(struct {
			Type  string `json:"type"`
			Value string `json:"value"`
		}{"integer", v.Integer})
	case "float":
		if math.IsNaN(v.Float) || math.IsInf(v.Float, 0) {
			return []byte(`{"type":"null"}`), nil
		}
		return json.Marshal(struct {
			Type  string  `json:"type"`
			Value float64 `json:"value"`
		}{"float", v.Float})
	case "text":
		return json.Marshal(struct {
			Type  string `json:"type"`
			Value string `json:"value"`
		}{"text", v.Text})
	case "blob":
		return json.Marshal(struct {
			Type   string `json:"type"`
			Base64 string `json:"base64"`
		}{"blob", v.Base64})
	}
	return nil, fmt.Errorf("unknown value type %q", engine.ClipIdent(v.Type))
}

func decodeBase64(s string) ([]byte, error) {
	s = strings.TrimRight(s, "=")
	return base64.RawStdEncoding.DecodeString(s)
}

func ValueToEngine(v Value) (engine.Value, error) {
	switch v.Type {
	case "null":
		return engine.Value{Kind: engine.KindNull}, nil
	case "integer":
		n, err := strconv.ParseInt(v.Integer, 10, 64)
		if err != nil {
			return engine.Value{}, fmt.Errorf("invalid integer value %q", engine.ClipIdent(v.Integer))
		}
		return engine.Value{Kind: engine.KindInt, Int: n}, nil
	case "float":
		return engine.Value{Kind: engine.KindFloat, Float: v.Float}, nil
	case "text":
		return engine.Value{Kind: engine.KindText, Text: v.Text}, nil
	case "blob":
		b, err := decodeBase64(v.Base64)
		if err != nil {
			return engine.Value{}, fmt.Errorf("invalid base64: %w", err)
		}
		return engine.Value{Kind: engine.KindBlob, Blob: b}, nil
	}
	return engine.Value{}, fmt.Errorf("unknown value type %q", engine.ClipIdent(v.Type))
}

func ValueFromEngine(v engine.Value) Value {
	switch v.Kind {
	case engine.KindInt:
		return Value{Type: "integer", Integer: strconv.FormatInt(v.Int, 10)}
	case engine.KindFloat:
		return Value{Type: "float", Float: v.Float}
	case engine.KindText:
		return Value{Type: "text", Text: v.Text}
	case engine.KindBlob:
		return Value{Type: "blob", Base64: base64.StdEncoding.EncodeToString(v.Blob)}
	}
	return Value{Type: "null"}
}

// StmtToEngine converts a wire statement. sqlText is the text resolved from
// s.SQLID by the caller; it is used only when s.SQLID is set.
func StmtToEngine(s Stmt, sqlText string) (engine.Stmt, error) {
	var out engine.Stmt
	switch {
	case s.SQL != nil && s.SQLID != nil:
		return out, errors.New("statement must not set both sql and sql_id")
	case s.SQL != nil:
		out.SQL = *s.SQL
	case s.SQLID != nil:
		out.SQL = sqlText
	default:
		return out, errors.New("statement must set one of sql and sql_id")
	}
	out.WantRows = s.WantRows == nil || *s.WantRows
	for i, a := range s.Args {
		v, err := ValueToEngine(a)
		if err != nil {
			return out, fmt.Errorf("arg %d: %w", i, err)
		}
		out.Args = append(out.Args, v)
	}
	if len(s.NamedArgs) > 0 {
		out.NamedArgs = make(map[string]engine.Value, len(s.NamedArgs))
		for _, na := range s.NamedArgs {
			v, err := ValueToEngine(na.Value)
			if err != nil {
				return out, fmt.Errorf("named arg %q: %w", engine.ClipIdent(na.Name), err)
			}
			out.NamedArgs[na.Name] = v
		}
	}
	return out, nil
}
