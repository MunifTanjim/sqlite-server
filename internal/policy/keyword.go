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
