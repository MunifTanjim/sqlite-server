package policy

import "strings"

// This file ports sqlite3GetToken from SQLite's tokenize.c (3.54.1). Every
// token boundary must match SQLite's: a token the policy reads differently
// from SQLite can hide SQL from the checks.

type tokKind int

const (
	tokEOF      tokKind = iota
	tokWord             // bare keyword or identifier
	tokQuoted           // "x", `x`, [x]
	tokString           // 'x'
	tokPunct            // operator or punctuation
	tokVariable         // ?N, $x, @x, :x, #x
	tokLiteral          // number or blob
	tokInvalid          // TK_ILLEGAL: SQLite rejects the statement
	tokSpace            // whitespace or comment, never returned by next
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

// isEq reports whether the token is TK_EQ, spelled "=" or "==".
func (t token) isEq() bool { return t.isPunct("=") || t.isPunct("==") }

type lexer struct {
	s   string
	pos int
}

// at returns z[i], or 0 past the end. SQLite reads SQL as a C string, so a NUL
// byte ends the input there too.
func at(z string, i int) byte {
	if i < len(z) {
		return z[i]
	}
	return 0
}

// isSpace is sqlite3Isspace. It includes '\v', which continues a run of
// whitespace but cannot start one (aiClass has no CC_SPACE for it).
func isSpace(c byte) bool { return c == ' ' || (c >= '\t' && c <= '\r') }

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func isXDigit(c byte) bool {
	return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// idChar is IdChar: sqlite3CtypeMap & 0x46.
func idChar(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 ||
		isDigit(c) || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// getToken returns the length and kind of the token at the start of z. It
// returns 0 at the end of input.
func getToken(z string) (int, tokKind) {
	c := at(z, 0)
	switch c {
	case 0: // CC_NUL
		return 0, tokEOF
	case ' ', '\t', '\n', '\f', '\r': // CC_SPACE
		i := 1
		for isSpace(at(z, i)) {
			i++
		}
		return i, tokSpace
	case '-': // CC_MINUS
		if at(z, 1) == '-' {
			i := 2
			for c := at(z, i); c != 0 && c != '\n'; c = at(z, i) {
				i++
			}
			return i, tokSpace
		}
		if at(z, 1) == '>' {
			if at(z, 2) == '>' {
				return 3, tokPunct
			}
			return 2, tokPunct
		}
		return 1, tokPunct
	case '(', ')', ';', '+', '*', '%', ',', '&', '~': // CC_LP ... CC_TILDA
		return 1, tokPunct
	case '/': // CC_SLASH
		if at(z, 1) != '*' || at(z, 2) == 0 {
			return 1, tokPunct
		}
		i, c := 3, at(z, 2)
		for c != '*' || at(z, i) != '/' {
			if c = at(z, i); c == 0 {
				break
			}
			i++
		}
		if c != 0 {
			i++
		}
		return i, tokSpace
	case '=': // CC_EQ
		if at(z, 1) == '=' {
			return 2, tokPunct
		}
		return 1, tokPunct
	case '<': // CC_LT
		switch at(z, 1) {
		case '=', '>', '<':
			return 2, tokPunct
		}
		return 1, tokPunct
	case '>': // CC_GT
		switch at(z, 1) {
		case '=', '>':
			return 2, tokPunct
		}
		return 1, tokPunct
	case '!': // CC_BANG
		if at(z, 1) != '=' {
			return 1, tokInvalid
		}
		return 2, tokPunct
	case '|': // CC_PIPE
		if at(z, 1) == '|' {
			return 2, tokPunct
		}
		return 1, tokPunct
	case '\'', '"', '`': // CC_QUOTE
		delim := c
		i := 1
		for c = at(z, i); c != 0; c = at(z, i) {
			if c == delim {
				if at(z, i+1) != delim {
					break
				}
				i++
			}
			i++
		}
		switch {
		case c == '\'':
			return i + 1, tokString
		case c != 0:
			return i + 1, tokQuoted
		}
		return i, tokInvalid
	case '.': // CC_DOT
		if !isDigit(at(z, 1)) {
			return 1, tokPunct
		}
		return number(z)
	case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9': // CC_DIGIT
		return number(z)
	case '[': // CC_QUOTE2
		i := 1
		for c != ']' {
			if c = at(z, i); c == 0 {
				return i, tokInvalid
			}
			i++
		}
		return i, tokQuoted
	case '?': // CC_VARNUM
		i := 1
		for isDigit(at(z, i)) {
			i++
		}
		return i, tokVariable
	case '$', '@', ':', '#': // CC_DOLLAR, CC_VARALPHA
		return variable(z)
	case 'x', 'X': // CC_X: a blob, else an identifier
		if at(z, 1) == '\'' {
			kind := tokLiteral
			i := 2
			for isXDigit(at(z, i)) {
				i++
			}
			if at(z, i) != '\'' || i%2 != 0 {
				kind = tokInvalid
				for c := at(z, i); c != 0 && c != '\''; c = at(z, i) {
					i++
				}
			}
			if at(z, i) != 0 {
				i++
			}
			return i, kind
		}
	case 0xEF: // CC_BOM: a UTF-8 BOM is whitespace, else an identifier
		if at(z, 1) == 0xBB && at(z, 2) == 0xBF {
			return 3, tokSpace
		}
	}
	// CC_KYWD0, CC_KYWD, CC_ID: a keyword or identifier runs over IdChar.
	if c == '_' || c >= 0x80 || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
		i := 1
		for idChar(at(z, i)) {
			i++
		}
		return i, tokWord
	}
	return 1, tokInvalid // CC_ILLEGAL
}

// number scans the CC_DIGIT branch: decimal, hex and float, with '_' digit
// separators (TK_QNUMBER). A number followed by IdChar is TK_ILLEGAL.
func number(z string) (int, tokKind) {
	digits := func(i int, ok func(byte) bool) int {
		for ok(at(z, i)) || at(z, i) == '_' {
			i++
		}
		return i
	}
	var i int
	if at(z, 0) == '0' && (at(z, 1) == 'x' || at(z, 1) == 'X') && isXDigit(at(z, 2)) {
		i = digits(3, isXDigit)
	} else {
		i = digits(0, isDigit)
		if at(z, i) == '.' {
			i = digits(i+1, isDigit)
		}
		if e := at(z, i); (e == 'e' || e == 'E') &&
			(isDigit(at(z, i+1)) || ((at(z, i+1) == '+' || at(z, i+1) == '-') && isDigit(at(z, i+2)))) {
			i = digits(i+2, isDigit)
		}
	}
	kind := tokLiteral
	for idChar(at(z, i)) {
		kind = tokInvalid
		i++
	}
	return i, kind
}

// variable scans the CC_DOLLAR and CC_VARALPHA branch. "::" may appear inside
// the name, and a TCL-style suffix "name(...)" runs to the next ')' or
// whitespace, so "$a('x)" is one token.
func variable(z string) (int, tokKind) {
	kind := tokVariable
	n := 0
	i := 1
	for c := at(z, i); c != 0; c = at(z, i) {
		if idChar(c) {
			n++
		} else if c == '(' && n > 0 {
			for {
				i++
				if c = at(z, i); c == 0 || isSpace(c) || c == ')' {
					break
				}
			}
			if c == ')' {
				i++
			} else {
				kind = tokInvalid
			}
			break
		} else if c == ':' && at(z, i+1) == ':' {
			i++
		} else {
			break
		}
		i++
	}
	if n == 0 {
		kind = tokInvalid
	}
	return i, kind
}

func (l *lexer) next() token {
	for {
		z := l.s[l.pos:]
		n, kind := getToken(z)
		l.pos += n
		switch kind {
		case tokEOF:
			return token{kind: tokEOF}
		case tokSpace:
			continue
		case tokWord:
			return token{kind: kind, text: lowerASCII(z[:n])}
		case tokString, tokQuoted:
			return token{kind: kind, text: unquote(z[:n])}
		}
		return token{kind: kind, text: z[:n]}
	}
}

// lowerASCII folds case as SQLite does for identifiers: ASCII only.
func lowerASCII(s string) string {
	i := 0
	for i < len(s) && (s[i] < 'A' || s[i] > 'Z') {
		i++
	}
	if i == len(s) {
		return s
	}
	b := []byte(s)
	for ; i < len(b); i++ {
		if c := b[i]; c >= 'A' && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// unquote strips the quotes of a complete quoted token and undoubles the
// closing quote. "[...]" has no escape.
func unquote(s string) string {
	body := s[1 : len(s)-1]
	if s[0] == '[' || strings.IndexByte(body, s[0]) < 0 {
		return body
	}
	var out []byte
	for i := 0; i < len(body); i++ {
		out = append(out, body[i])
		if body[i] == s[0] {
			i++
		}
	}
	return string(out)
}
