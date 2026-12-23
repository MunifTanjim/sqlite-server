package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestJSONLogKeys(t *testing.T) {
	var buf bytes.Buffer
	l, err := New("json", &buf)
	if err != nil {
		t.Fatal(err)
	}
	l.Info("hello", "k", 1)
	l.Warn("hello", "k", 1)
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines: %q", len(lines), buf.String())
	}
	for i, want := range []string{"INFO", "WARNING"} {
		var m map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &m); err != nil {
			t.Fatal(err)
		}
		if m["severity"] != want || m["message"] != "hello" || m["k"] != float64(1) {
			t.Fatalf("line %d: %v", i, m)
		}
		if _, ok := m["time"]; !ok {
			t.Fatalf("line %d has no time: %v", i, m)
		}
		if _, ok := m["level"]; ok {
			t.Fatalf("line %d has level: %v", i, m)
		}
		if _, ok := m["msg"]; ok {
			t.Fatalf("line %d has msg: %v", i, m)
		}
	}
}

func TestTextLogFormat(t *testing.T) {
	var buf bytes.Buffer
	l, err := New("text", &buf)
	if err != nil {
		t.Fatal(err)
	}
	l.Info("hello")
	if !strings.Contains(buf.String(), "msg=hello") {
		t.Fatalf("output = %q", buf.String())
	}
}

func TestUnknownLogFormat(t *testing.T) {
	if _, err := New("xml", &bytes.Buffer{}); err == nil {
		t.Fatal("expected an error")
	}
}

func TestCustomLevelsMapToFourValues(t *testing.T) {
	for _, c := range []struct {
		level slog.Level
		want  string
	}{
		{slog.LevelDebug - 4, "DEBUG"},
		{slog.LevelDebug, "DEBUG"},
		{slog.LevelInfo + 2, "INFO"},
		{slog.LevelWarn + 2, "WARNING"},
		{slog.LevelError + 4, "ERROR"},
	} {
		a := replaceAttr(nil, slog.Any(slog.LevelKey, c.level))
		if a.Key != "severity" || a.Value.String() != c.want {
			t.Fatalf("level %v: got %s=%s, want severity=%s", c.level, a.Key, a.Value, c.want)
		}
	}
}
