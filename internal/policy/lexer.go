package policy

import "strings"

type tokKind int

const (
	tokEOF     tokKind = iota
	tokWord            // bare keyword or identifier
	tokQuoted          // "x", `x`, [x]
	tokString          // 'x'
	tokPunct           // single punctuation character
	tokInvalid         // unterminated quote or string
)

type token struct {
	kind tokKind
	text string // lowercased for tokWord; unquoted for tokQuoted/tokString
}

// isName reports whether the token can serve as an identifier. SQLite also
// accepts string literals as pragma names.
func (t token) isName() bool {
	return t.kind == tokWord || t.kind == tokQuoted || t.kind == tokString
}

func (t token) isPunct(c string) bool { return t.kind == tokPunct && t.text == c }

type lexer struct {
	s   string
	pos int
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 ||
		(c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// skipTrivia skips whitespace and comments. Comments do not nest; an
// unterminated block comment runs to the end of input, as in SQLite.
func (l *lexer) skipTrivia() {
	for l.pos < len(l.s) {
		c := l.s[l.pos]
		switch {
		case isSpace(c):
			l.pos++
		case c == '-' && l.pos+1 < len(l.s) && l.s[l.pos+1] == '-':
			i := strings.IndexByte(l.s[l.pos:], '\n')
			if i < 0 {
				l.pos = len(l.s)
			} else {
				l.pos += i + 1
			}
		case c == '/' && l.pos+1 < len(l.s) && l.s[l.pos+1] == '*':
			i := strings.Index(l.s[l.pos+2:], "*/")
			if i < 0 {
				l.pos = len(l.s)
			} else {
				l.pos += 2 + i + 2
			}
		default:
			return
		}
	}
}

// quoted reads a quoted run starting at l.pos with the given closing byte,
// where a doubled closing byte is an escape (not for brackets).
func (l *lexer) quoted(closer byte, doubled bool) (string, bool) {
	var b strings.Builder
	i := l.pos + 1
	for i < len(l.s) {
		if l.s[i] == closer {
			if doubled && i+1 < len(l.s) && l.s[i+1] == closer {
				b.WriteByte(closer)
				i += 2
				continue
			}
			l.pos = i + 1
			return b.String(), true
		}
		b.WriteByte(l.s[i])
		i++
	}
	l.pos = len(l.s)
	return "", false
}

func (l *lexer) next() token {
	l.skipTrivia()
	if l.pos >= len(l.s) {
		return token{kind: tokEOF}
	}
	c := l.s[l.pos]
	switch {
	case c == '\'':
		if s, ok := l.quoted('\'', true); ok {
			return token{kind: tokString, text: s}
		}
		return token{kind: tokInvalid}
	case c == '"' || c == '`':
		if s, ok := l.quoted(c, true); ok {
			return token{kind: tokQuoted, text: s}
		}
		return token{kind: tokInvalid}
	case c == '[':
		if s, ok := l.quoted(']', false); ok {
			return token{kind: tokQuoted, text: s}
		}
		return token{kind: tokInvalid}
	case isWordByte(c):
		start := l.pos
		for l.pos < len(l.s) && isWordByte(l.s[l.pos]) {
			l.pos++
		}
		return token{kind: tokWord, text: strings.ToLower(l.s[start:l.pos])}
	}
	l.pos++
	return token{kind: tokPunct, text: string(c)}
}
