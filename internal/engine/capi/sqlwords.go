package capi

import "strings"

func isReadonly(sql string, words []string) bool {
	if len(words) == 0 {
		return false
	}
	switch words[0] {
	case "SELECT", "EXPLAIN":
		return true
	case "WITH":
		for _, w := range words[1:] {
			switch w {
			case "INSERT", "UPDATE", "DELETE", "REPLACE":
				return false
			}
		}
		return true
	case "PRAGMA":
		stripped := stripComments(sql)
		return !strings.ContainsAny(stripped, "=(")
	}
	return false
}

// stripComments removes SQL comments, leaving string literals untouched.
func stripComments(sql string) string {
	var b strings.Builder
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		switch {
		case ch == '\'' || ch == '"' || ch == '`':
			j := i + 1
			for j < len(sql) && sql[j] != ch {
				j++
			}
			end := min(j+1, len(sql))
			b.WriteString(sql[i:end])
			i = end - 1
		case ch == '-' && i+1 < len(sql) && sql[i+1] == '-':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
		case ch == '/' && i+1 < len(sql) && sql[i+1] == '*':
			end := strings.Index(sql[i+2:], "*/")
			if end < 0 {
				return b.String()
			}
			i += end + 3
			b.WriteByte(' ')
		default:
			b.WriteByte(ch)
		}
	}
	return b.String()
}

// sqlWords returns the upper-cased bare words of sql outside comments and
// string literals.
func sqlWords(sql string) []string {
	s := stripComments(sql)
	var words []string
	for i := 0; i < len(s); {
		ch := s[i]
		switch {
		case ch == '\'' || ch == '"' || ch == '`':
			j := i + 1
			for j < len(s) && s[j] != ch {
				j++
			}
			i = j + 1
		case isWordByte(ch):
			j := i
			for j < len(s) && isWordByte(s[j]) {
				j++
			}
			words = append(words, strings.ToUpper(s[i:j]))
			i = j
		default:
			i++
		}
	}
	return words
}

func isWordByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// isDML reports whether sql is an INSERT, REPLACE, UPDATE or DELETE statement,
// including one that follows a WITH clause.
func isDML(sql string) bool {
	words := sqlWords(sql)
	if len(words) == 0 {
		return false
	}
	switch words[0] {
	case "INSERT", "REPLACE", "UPDATE", "DELETE":
		return true
	case "WITH":
		for _, w := range words[1:] {
			switch w {
			case "INSERT", "REPLACE", "UPDATE", "DELETE":
				return true
			}
		}
	}
	return false
}

// readsJournalMode reports whether sql is `PRAGMA [schema.]journal_mode`.
func readsJournalMode(sql string) bool {
	words := sqlWords(sql)
	if len(words) < 2 || len(words) > 3 || words[0] != "PRAGMA" || words[len(words)-1] != "JOURNAL_MODE" {
		return false
	}
	return !strings.ContainsAny(stripComments(sql), "=(")
}
