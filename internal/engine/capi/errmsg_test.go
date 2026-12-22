package capi

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

func TestTruncateMessage(t *testing.T) {
	got := truncateMessage(strings.Repeat("é", 5000))
	if !utf8.ValidString(got) {
		t.Fatal("invalid UTF-8")
	}
	if len(got) > maxErrorBytes+len(truncatedMarker) {
		t.Fatalf("len %d", len(got))
	}
	if !strings.HasSuffix(got, truncatedMarker) {
		t.Fatalf("no marker: %q", got[len(got)-20:])
	}
	exact := strings.Repeat("a", maxErrorBytes)
	if truncateMessage(exact) != exact {
		t.Fatal("4096-byte message changed")
	}
	over := truncateMessage(strings.Repeat("a", maxErrorBytes+1))
	if over != strings.Repeat("a", maxErrorBytes)+truncatedMarker {
		t.Fatalf("4097-byte message: len %d", len(over))
	}
}

func TestMapErrorCodes(t *testing.T) {
	for rc, want := range map[int32]string{7: "SQLITE_NOMEM", 18: "SQLITE_TOOBIG"} {
		if got := mapError(rc, "").(*engine.Error).Code; got != want {
			t.Errorf("mapError(%d) code = %q, want %q", rc, got, want)
		}
	}
}
