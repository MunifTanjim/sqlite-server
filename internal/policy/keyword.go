package policy

import "strings"

// FirstKeyword returns the upper-cased first word of sql, skipping
// whitespace and comments. It returns "" when there is none.
func FirstKeyword(sql string) string {
	l := &lexer{s: sql}
	if t := l.next(); t.kind == tokWord {
		return strings.ToUpper(t.text)
	}
	return ""
}

// IsRollback reports whether sql is exactly one ROLLBACK statement that ends
// the transaction: ROLLBACK [TRANSACTION [name]] with an optional trailing
// semicolon. ROLLBACK TO a savepoint is not one.
func IsRollback(sql string) bool {
	l := &lexer{s: sql}
	if t := l.next(); t.kind != tokWord || t.text != "rollback" {
		return false
	}
	t := l.next()
	if t.kind == tokWord && t.text == "transaction" {
		t = l.next()
		if t.isName() && t.text != "to" {
			t = l.next()
		}
	}
	if t.isPunct(";") {
		t = l.next()
	}
	return t.kind == tokEOF
}
