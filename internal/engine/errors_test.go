package engine

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestClipIdent(t *testing.T) {
	if got := ClipIdent("abc"); got != "abc" {
		t.Fatalf("short: %q", got)
	}
	exact := strings.Repeat("x", 256)
	if got := ClipIdent(exact); got != exact {
		t.Fatalf("256 bytes cut to %d", len(got))
	}
	got := ClipIdent(strings.Repeat("é", 200))
	if !strings.HasSuffix(got, "…") || len(got) > 256+len("…") || !utf8.ValidString(got) {
		t.Fatalf("long: %d bytes, valid %v, %q", len(got), utf8.ValidString(got), got[len(got)-8:])
	}
}
