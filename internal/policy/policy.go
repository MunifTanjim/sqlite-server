// Package policy rejects statements that could escape a tenant's database or
// change engine modes. It must be applied to every statement before it
// reaches the engine.
package policy

import (
	"fmt"
	"strings"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

// readPragmas may be used in read form. argPragmas is the subset that also
// accepts an argument in call form without changing state.
var readPragmas = setOf(
	"table_info", "table_xinfo", "table_list", "index_list", "index_info",
	"index_xinfo", "foreign_key_list", "foreign_key_check", "integrity_check",
	"quick_check", "user_version", "schema_version", "page_count", "page_size",
	"freelist_count", "data_version", "foreign_keys", "defer_foreign_keys",
	"function_list", "pragma_list",
)

var argPragmas = setOf(
	"table_info", "table_xinfo", "table_list", "index_list", "index_info",
	"index_xinfo", "foreign_key_list", "foreign_key_check", "integrity_check",
	"quick_check",
)

// readFormOnly pragmas may be read but never assigned or called with a value.
var readFormOnly = setOf(
	"journal_mode", "synchronous", "busy_timeout", "cache_size", "encoding", "auto_vacuum",
)

// writePragmas may be assigned when the stream is not read-only.
var writePragmas = setOf("foreign_keys", "defer_foreign_keys", "user_version")

// pragmaFuncs are the pragma_<name> table-valued functions allowed in queries.
// Pragmas that can be assigned or that take a value argument are excluded.
var pragmaFuncs = func() map[string]bool {
	m := map[string]bool{}
	for k := range readPragmas {
		if !writePragmas[k] && k != "page_size" && k != "schema_version" {
			m[k] = true
		}
	}
	return m
}()

func setOf(names ...string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}

func blocked(format string, args ...any) error {
	return &engine.Error{Code: "BLOCKED", Message: fmt.Sprintf(format, args...)}
}

// Check validates the text of a single statement.
func Check(sql string, readOnly bool) error {
	if err := scanAll(sql); err != nil {
		return err
	}
	l := &lexer{s: sql}
	t, ok := statementStart(l)
	if !ok {
		return blocked("statement blocked: malformed EXPLAIN")
	}

	if t.kind == tokWord || t.kind == tokQuoted {
		switch strings.ToLower(t.text) {
		case "vacuum", "attach", "detach":
			return blocked("%s is not allowed", strings.ToUpper(t.text))
		case "begin":
			if t.kind == tokWord && readOnly {
				if m := l.next(); m.kind == tokWord && (m.text == "immediate" || m.text == "exclusive") {
					return blocked("BEGIN %s is not allowed on a read-only stream", strings.ToUpper(m.text))
				}
			}
		case "pragma":
			if t.kind == tokWord {
				return checkPragma(l, readOnly)
			}
		}
	}
	return nil
}

// connPragmas are the client-assignable pragmas whose value stays on the
// connection after the stream ends.
var connPragmas = setOf("foreign_keys", "defer_foreign_keys")

// ChangesConnection reports whether sql assigns a pragma whose value stays on
// the connection: the assignment or call form of foreign_keys or
// defer_foreign_keys. EXPLAIN counts, as SQLite applies these pragmas while
// preparing the statement.
func ChangesConnection(sql string) bool {
	l := &lexer{s: sql}
	t, ok := statementStart(l)
	if !ok || t.kind != tokWord || t.text != "pragma" {
		return false
	}
	name, nxt, ok := pragmaHead(l)
	return ok && (nxt.isEq() || nxt.isPunct("(")) && connPragmas[name]
}

// statementStart returns the first token of the statement after leading ';'
// and an EXPLAIN [QUERY PLAN] prefix. ok is false for a malformed EXPLAIN.
func statementStart(l *lexer) (t token, ok bool) {
	t = l.next()
	for t.isPunct(";") {
		t = l.next()
	}
	if t.kind == tokWord && t.text == "explain" {
		t = l.next()
		if t.kind == tokWord && t.text == "query" {
			if p := l.next(); p.kind != tokWord || p.text != "plan" {
				return t, false
			}
			t = l.next()
		}
	}
	return t, true
}

// pragmaHead reads "[schema.]name" after PRAGMA and returns the lowercased
// name and the token after it.
func pragmaHead(l *lexer) (name string, nxt token, ok bool) {
	n := l.next()
	if !n.isName() {
		return "", token{}, false
	}
	nxt = l.next()
	if nxt.isPunct(".") {
		n = l.next()
		if !n.isName() {
			return "", token{}, false
		}
		nxt = l.next()
	}
	return strings.ToLower(n.text), nxt, true
}

// scanAll walks every token of the text. It rejects any content after a
// top-level ';' (so only one statement is accepted), pragma_<name>
// table-valued functions outside the allowlist, and TEMP objects: CREATE
// TEMP|TEMPORARY and any "temp." schema qualifier (bare, quoted or string
// form). TEMP storage is not bounded by max_page_count, so it would bypass
// the database size limit. A table alias or CTE named temp used as a
// qualifier is rejected too.
//
// CREATE TRIGGER bodies contain ';' and cannot be split reliably
// without a full parser (BEGIN/END can be identifiers). For triggers, any
// VACUUM/ATTACH/DETACH/PRAGMA word is rejected (none is legal in a trigger
// body) and the text must end with "; END" plus an optional ';'.
func scanAll(sql string) error {
	l := &lexer{s: sql}
	var head []string
	seenStmt, afterSemi := false, false
	// last significant tokens, oldest first
	var tail [3]token
	for t := l.next(); t.kind != tokEOF; t = l.next() {
		prev := tail[2]
		if prev.kind == tokWord && prev.text == "create" && t.kind == tokWord && (t.text == "temp" || t.text == "temporary") {
			return blocked("TEMP objects are not allowed")
		}
		if t.isPunct(".") && prev.isName() && strings.EqualFold(prev.text, "temp") {
			return blocked("the temp schema is not allowed")
		}
		trigger := isTrigger(head)
		if t.isPunct(";") {
			if seenStmt && !trigger {
				afterSemi = true
			}
		} else {
			if afterSemi {
				return blocked("multiple statements are not allowed")
			}
			seenStmt = true
			if t.kind == tokWord && len(head) < 3 {
				head = append(head, t.text)
			}
			if trigger && (t.kind == tokWord || t.kind == tokQuoted) {
				switch strings.ToLower(t.text) {
				case "vacuum", "attach", "detach", "pragma":
					return blocked("%s is not allowed in a trigger", strings.ToUpper(t.text))
				}
			}
			if t.isName() && strings.HasPrefix(strings.ToLower(t.text), "pragma_") {
				if !PragmaFuncAllowed(t.text[len("pragma_"):]) {
					return blocked("pragma function %q is not allowed", t.text)
				}
			}
		}
		tail[0], tail[1], tail[2] = tail[1], tail[2], t
	}
	if isTrigger(head) {
		isEnd := func(t token) bool { return t.kind == tokWord && t.text == "end" }
		ok := (isEnd(tail[2]) && tail[1].isPunct(";")) ||
			(tail[2].isPunct(";") && isEnd(tail[1]) && tail[0].isPunct(";"))
		if !ok {
			return blocked("multiple statements are not allowed")
		}
	}
	return nil
}

func isTrigger(head []string) bool {
	return len(head) >= 2 && head[0] == "create" && head[1] == "trigger"
}

func checkPragma(l *lexer, readOnly bool) error {
	pragma, nxt, ok := pragmaHead(l)
	if !ok {
		return blocked("PRAGMA blocked: cannot identify pragma name")
	}
	hasArg := nxt.isEq() || nxt.isPunct("(")
	if !hasArg && nxt.kind != tokEOF && !nxt.isPunct(";") {
		return blocked("PRAGMA %s is not allowed in this form", pragma)
	}
	// The assignment form of an argPragmas name is read-only too, but only
	// the call form is accepted from clients.
	if PragmaAllowed(pragma, hasArg, readOnly) && (!nxt.isEq() || writePragmas[pragma]) {
		return nil
	}
	switch {
	case !hasArg:
		return blocked("PRAGMA %s is not allowed", pragma)
	case readOnly && writePragmas[pragma]:
		return blocked("PRAGMA %s cannot be changed on a read-only stream", pragma)
	}
	return blocked("PRAGMA %s cannot be set", pragma)
}

// PragmaAllowed reports whether a client may run pragma name (any case),
// with an argument (assignment or call form) when hasArg is set.
func PragmaAllowed(name string, hasArg, readOnly bool) bool {
	name = strings.ToLower(name)
	if !hasArg {
		return readPragmas[name] || readFormOnly[name]
	}
	return (writePragmas[name] && !readOnly) || argPragmas[name]
}

// PragmaFuncAllowed reports whether a client may use the pragma_<name>
// table-valued function; name is given without the prefix, in any case.
func PragmaFuncAllowed(name string) bool { return pragmaFuncs[strings.ToLower(name)] }
