package engine

import "unicode/utf8"

// Error is an engine error carrying a Hrana-style error code.
type Error struct {
	Code         string
	ExtendedCode string
	Message      string
}

func (e *Error) Error() string { return e.Message }

const maxIdentBytes = 256

// ClipIdent cuts s to at most 256 bytes, at a UTF-8 sequence boundary, and
// appends "…" if it was cut. Client-supplied names and values quoted in error
// messages go through it.
func ClipIdent(s string) string {
	if len(s) <= maxIdentBytes {
		return s
	}
	i := maxIdentBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i] + "…"
}
