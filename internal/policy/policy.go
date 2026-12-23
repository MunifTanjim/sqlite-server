// Package policy rejects statements that could escape a tenant's database or
// change engine modes. It must be applied to every statement before it
// reaches the engine.
package policy

import (
	"fmt"
	"slices"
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

// Result is what Check learns about a statement it allows.
type Result struct {
	// FTSCandidates are the tables, unqualified and unquoted, that the
	// statement inserts into with a column of the table's own name: the form
	// of an FTS5 command. Whether a candidate is an FTS5 table depends on the
	// schema, which the caller must look up.
	FTSCandidates []string
	// NewTable is the name of the table a CREATE VIRTUAL TABLE creates, or
	// the new name of an ALTER TABLE ... RENAME TO; "" otherwise. SQLite
	// resolves a trigger body by name when the trigger fires, so a trigger
	// stored while the name was free or a regular table can reach an FTS5
	// table created or renamed later. The caller must check stored triggers.
	NewTable string
}

// Check validates the text of a single statement.
func Check(sql string, readOnly bool) (Result, error) {
	cands, err := scanAll(sql)
	if err != nil {
		return Result{}, err
	}
	return Result{FTSCandidates: cands, NewTable: newTableName(sql)}, checkStatement(sql, readOnly)
}

func checkStatement(sql string, readOnly bool) error {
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
//
// It also returns the FTS5 command candidates (see Result), found anywhere
// in the text, including trigger bodies and WITH ... INSERT.
func scanAll(sql string) ([]string, error) {
	l := &lexer{s: sql}
	var head []string
	seenStmt, afterSemi := false, false
	// last significant tokens, oldest first
	var tail [3]token
	var fts ftsMatcher
	for t := l.next(); t.kind != tokEOF; t = l.next() {
		fts.next(t)
		prev := tail[2]
		if prev.kind == tokWord && prev.text == "create" && t.kind == tokWord && (t.text == "temp" || t.text == "temporary") {
			return nil, blocked("TEMP objects are not allowed")
		}
		if t.isPunct(".") && prev.isName() && strings.EqualFold(prev.text, "temp") {
			return nil, blocked("the temp schema is not allowed")
		}
		trigger := isTrigger(head)
		if t.isPunct(";") {
			if seenStmt && !trigger {
				afterSemi = true
			}
		} else {
			if afterSemi {
				return nil, blocked("multiple statements are not allowed")
			}
			seenStmt = true
			if t.kind == tokWord && len(head) < 3 {
				head = append(head, t.text)
			}
			if trigger && (t.kind == tokWord || t.kind == tokQuoted) {
				switch strings.ToLower(t.text) {
				case "vacuum", "attach", "detach", "pragma":
					return nil, blocked("%s is not allowed in a trigger", strings.ToUpper(t.text))
				}
			}
			if t.isName() && strings.HasPrefix(strings.ToLower(t.text), "pragma_") {
				if !PragmaFuncAllowed(t.text[len("pragma_"):]) {
					return nil, blocked("pragma function %q is not allowed", engine.ClipIdent(t.text))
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
			return nil, blocked("multiple statements are not allowed")
		}
	}
	return fts.cands, nil
}

// ftsMatcher finds INTO name [. name] [[AS] alias] ( column {, column} )
// where a column equals the table name. FTS5 reads a non-NULL value in that
// column as a command wherever the column is in the list. SQLite requires AS
// before an INSERT alias; a bare alias is accepted too, except the words that
// can follow the table name with a '('.
type ftsMatcher struct {
	state int
	table string
	found bool
	cands []string
}

const (
	ftsIdle = iota
	ftsInto
	ftsName
	ftsDot
	ftsQualified
	ftsAs
	ftsAlias
	ftsColumn
	ftsAfterColumn
)

func (m *ftsMatcher) next(t token) {
	switch m.state {
	case ftsInto:
		if t.isName() {
			m.table, m.state = t.text, ftsName
			return
		}
	case ftsName, ftsQualified:
		switch {
		case t.isPunct(".") && m.state == ftsName:
			m.state = ftsDot
			return
		case t.isPunct("("):
			m.found, m.state = false, ftsColumn
			return
		case t.kind == tokWord && t.text == "as":
			m.state = ftsAs
			return
		case t.kind == tokWord && (t.text == "values" || t.text == "select"):
		case t.isName():
			m.state = ftsAlias
			return
		}
	case ftsDot:
		if t.isName() {
			m.table, m.state = t.text, ftsQualified
			return
		}
	case ftsAs:
		if t.isName() {
			m.state = ftsAlias
			return
		}
	case ftsAlias:
		if t.isPunct("(") {
			m.found, m.state = false, ftsColumn
			return
		}
	case ftsColumn:
		if t.isName() {
			m.found = m.found || strings.EqualFold(t.text, m.table)
			m.state = ftsAfterColumn
			return
		}
	case ftsAfterColumn:
		switch {
		case t.isPunct(","):
			m.state = ftsColumn
			return
		case t.isPunct(")"):
			if m.found && !slices.Contains(m.cands, m.table) {
				m.cands = append(m.cands, m.table)
			}
		}
	}
	m.state = ftsIdle
	if t.kind == tokWord && t.text == "into" {
		m.state = ftsInto
	}
}

// IsFTS5Schema reports whether sql, the sql column of a sqlite_schema row,
// creates a virtual table using the fts5 module, or creates a virtual table
// whose module it cannot identify.
func IsFTS5Schema(sql string) bool {
	l := &lexer{s: sql}
	for _, w := range []string{"create", "virtual", "table"} {
		if t := l.next(); t.kind != tokWord || t.text != w {
			return false
		}
	}
	_, t, ok := vtabName(l)
	if !ok || t.kind != tokWord || t.text != "using" {
		return true
	}
	mod := l.next()
	return !mod.isName() || strings.EqualFold(mod.text, "fts5")
}

// vtabName reads "[IF NOT EXISTS] [schema.]name" after CREATE VIRTUAL TABLE
// and returns the name and the token after it.
func vtabName(l *lexer) (name string, nxt token, ok bool) {
	t := l.next()
	if t.kind == tokWord && t.text == "if" {
		for _, w := range []string{"not", "exists"} {
			if t := l.next(); t.kind != tokWord || t.text != w {
				return "", token{}, false
			}
		}
		t = l.next()
	}
	if !t.isName() {
		return "", token{}, false
	}
	name = t.text
	if nxt = l.next(); nxt.isPunct(".") {
		t = l.next()
		if !t.isName() {
			return "", token{}, false
		}
		name, nxt = t.text, l.next()
	}
	return name, nxt, true
}

// newTableName returns the table a statement brings into being under a name
// that a stored trigger could already use: the name of CREATE VIRTUAL TABLE
// and the new name of ALTER TABLE ... RENAME TO. It is "" for any other
// statement.
func newTableName(sql string) string {
	l := &lexer{s: sql}
	t, ok := statementStart(l)
	if !ok || t.kind != tokWord {
		return ""
	}
	word := func(w string) bool { t := l.next(); return t.kind == tokWord && t.text == w }
	switch t.text {
	case "create":
		if !word("virtual") || !word("table") {
			return ""
		}
		name, _, _ := vtabName(l)
		return name
	case "alter":
		if !word("table") {
			return ""
		}
		if t = l.next(); !t.isName() {
			return ""
		}
		if t = l.next(); t.isPunct(".") {
			if !l.next().isName() {
				return ""
			}
			t = l.next()
		}
		if t.kind != tokWord || t.text != "rename" || !word("to") {
			return ""
		}
		if t = l.next(); !t.isName() {
			return ""
		}
		// ALTER TABLE t RENAME to TO x renames a column named to.
		if n := l.next(); n.kind != tokEOF && !n.isPunct(";") {
			return ""
		}
		return t.text
	}
	return ""
}

// FTSCandidates returns the FTS5 command candidates (see Result) of sql,
// which need not pass Check: it is for stored trigger definitions.
func FTSCandidates(sql string) []string {
	l := &lexer{s: sql}
	var m ftsMatcher
	for t := l.next(); t.kind != tokEOF; t = l.next() {
		m.next(t)
	}
	return m.cands
}

func isTrigger(head []string) bool {
	return len(head) >= 2 && head[0] == "create" && head[1] == "trigger"
}

func checkPragma(l *lexer, readOnly bool) error {
	pragma, nxt, ok := pragmaHead(l)
	if !ok {
		return blocked("PRAGMA blocked: cannot identify pragma name")
	}
	name := engine.ClipIdent(pragma)
	hasArg := nxt.isEq() || nxt.isPunct("(")
	if !hasArg && nxt.kind != tokEOF && !nxt.isPunct(";") {
		return blocked("PRAGMA %s is not allowed in this form", name)
	}
	// The assignment form of an argPragmas name is read-only too, but only
	// the call form is accepted from clients.
	if PragmaAllowed(pragma, hasArg, readOnly) && (!nxt.isEq() || writePragmas[pragma]) {
		return nil
	}
	switch {
	case !hasArg:
		return blocked("PRAGMA %s is not allowed", name)
	case readOnly && writePragmas[pragma]:
		return blocked("PRAGMA %s cannot be changed on a read-only stream", name)
	}
	return blocked("PRAGMA %s cannot be set", name)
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
