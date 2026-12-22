package capi

// This file ports sqlite3_complete from SQLite's complete.c. turso's
// sqlite3_complete does not track CREATE TRIGGER ... END and ends a statement
// at a ';' inside a trailing "--" comment, so both profiles use this one.

type sqlToken uint8

const (
	tkSemi sqlToken = iota
	tkWS
	tkOther
	tkExplain
	tkCreate
	tkTemp
	tkTrigger
	tkEnd
)

// completeTrans is the state machine of complete.c. State 1 means the text so
// far ends a complete statement; states 5 to 7 are inside a trigger body.
var completeTrans = [8][8]uint8{
	//          SEMI WS OTHER EXPLAIN CREATE TEMP TRIGGER END
	/* 0 INVALID */ {1, 0, 2, 3, 4, 2, 2, 2},
	/* 1 START   */ {1, 1, 2, 3, 4, 2, 2, 2},
	/* 2 NORMAL  */ {1, 2, 2, 2, 2, 2, 2, 2},
	/* 3 EXPLAIN */ {1, 3, 3, 2, 4, 2, 2, 2},
	/* 4 CREATE  */ {1, 4, 2, 2, 2, 4, 5, 2},
	/* 5 TRIGGER */ {6, 5, 5, 5, 5, 5, 5, 5},
	/* 6 SEMI    */ {6, 6, 5, 5, 5, 5, 5, 7},
	/* 7 END     */ {1, 7, 5, 5, 5, 5, 5, 5},
}

// nextToken classifies the token at sql[i] and returns the index just past
// it. ok is false for an unterminated comment, string or bracketed
// identifier, which runs to the end of sql. A "--" comment without a newline
// counts as unterminated, as in the pinned SQLite's sqlite3_complete.
func nextToken(sql string, i int) (tok sqlToken, end int, ok bool) {
	switch c := sql[i]; c {
	case ';':
		return tkSemi, i + 1, true
	case ' ', '\r', '\t', '\n', '\f':
		return tkWS, i + 1, true
	case '/':
		if i+1 >= len(sql) || sql[i+1] != '*' {
			return tkOther, i + 1, true
		}
		for j := i + 2; j+1 < len(sql); j++ {
			if sql[j] == '*' && sql[j+1] == '/' {
				return tkWS, j + 2, true
			}
		}
		return tkWS, len(sql), false
	case '-':
		if i+1 >= len(sql) || sql[i+1] != '-' {
			return tkOther, i + 1, true
		}
		for j := i + 2; j < len(sql); j++ {
			if sql[j] == '\n' {
				return tkWS, j + 1, true
			}
		}
		return tkWS, len(sql), false
	case '[', '`', '"', '\'':
		closer := c
		if c == '[' {
			closer = ']'
		}
		for j := i + 1; j < len(sql); j++ {
			if sql[j] == closer {
				return tkOther, j + 1, true
			}
		}
		return tkOther, len(sql), false
	}
	if !isIDChar(sql[i]) {
		return tkOther, i + 1, true
	}
	j := i
	for j < len(sql) && isIDChar(sql[j]) {
		j++
	}
	return keywordToken(sql[i:j]), j, true
}

// isIDChar matches SQLite's IdChar: letters, digits, '_', '$' and every byte
// of 0x80 or above.
func isIDChar(b byte) bool {
	return isWordByte(b) || b == '$' || b >= 0x80
}

func keywordToken(w string) sqlToken {
	switch {
	case equalFoldASCII(w, "create"):
		return tkCreate
	case equalFoldASCII(w, "trigger"):
		return tkTrigger
	case equalFoldASCII(w, "temp"), equalFoldASCII(w, "temporary"):
		return tkTemp
	case equalFoldASCII(w, "end"):
		return tkEnd
	case equalFoldASCII(w, "explain"):
		return tkExplain
	}
	return tkOther
}

func equalFoldASCII(s, lower string) bool {
	if len(s) != len(lower) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

// complete reports whether sql ends with a complete statement, as
// sqlite3_complete does.
func complete(sql string) bool {
	state := uint8(0)
	for i := 0; i < len(sql); {
		tok, end, ok := nextToken(sql, i)
		if !ok {
			return false
		}
		state = completeTrans[state][tok]
		i = end
	}
	return state == 1
}

// statementEnd returns the length of the shortest prefix of sql that ends at a
// ';' and is complete, or len(sql) when there is none.
func statementEnd(sql string) int {
	state := uint8(0)
	for i := 0; i < len(sql); {
		tok, end, ok := nextToken(sql, i)
		if !ok {
			return len(sql)
		}
		state = completeTrans[state][tok]
		if tok == tkSemi && state == 1 {
			return end
		}
		i = end
	}
	return len(sql)
}

// blankSQL reports whether sql holds only whitespace, comments and, when
// semis is set, semicolons. An unterminated comment counts as a comment, as
// it does for SQLite's tokenizer.
func blankSQL(sql string, semis bool) bool {
	for i := 0; i < len(sql); {
		tok, end, _ := nextToken(sql, i)
		if tok != tkWS && !(semis && tok == tkSemi) {
			return false
		}
		i = end
	}
	return true
}
