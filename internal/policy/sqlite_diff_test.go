package policy

import (
	"math/rand"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	"github.com/ebitengine/purego"

	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest/libpath"
)

type rawToken struct {
	off  int
	text string
	kind tokKind
}

func rawTokens(s string) []rawToken {
	var out []rawToken
	for pos := 0; ; {
		n, k := getToken(s[pos:])
		if k == tokEOF {
			return out
		}
		if k != tokSpace {
			out = append(out, rawToken{pos, s[pos : pos+n], k})
		}
		pos += n
	}
}

type sqliteLib struct {
	db       uintptr
	prepare  func(db uintptr, sql *byte, n int32, stmt, tail *uintptr) int32
	errmsg   func(db uintptr) string
	erroff   func(db uintptr) int32
	pcount   func(stmt uintptr) int32
	pname    func(stmt uintptr, i int32) string
	finalize func(stmt uintptr) int32
}

func loadSQLite(t *testing.T) *sqliteLib {
	h, err := purego.Dlopen(libpath.LibPath(t, "sqlite"), purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		t.Fatal(err)
	}
	l := &sqliteLib{}
	var open func(path string, db *uintptr, flags int32, vfs uintptr) int32
	var closeDB func(db uintptr) int32
	purego.RegisterLibFunc(&open, h, "sqlite3_open_v2")
	purego.RegisterLibFunc(&closeDB, h, "sqlite3_close")
	purego.RegisterLibFunc(&l.prepare, h, "sqlite3_prepare_v2")
	purego.RegisterLibFunc(&l.errmsg, h, "sqlite3_errmsg")
	purego.RegisterLibFunc(&l.erroff, h, "sqlite3_error_offset")
	purego.RegisterLibFunc(&l.pcount, h, "sqlite3_bind_parameter_count")
	purego.RegisterLibFunc(&l.pname, h, "sqlite3_bind_parameter_name")
	purego.RegisterLibFunc(&l.finalize, h, "sqlite3_finalize")
	const openReadWriteCreate = 0x6
	if rc := open(":memory:", &l.db, openReadWriteCreate, 0); rc != 0 {
		t.Fatalf("sqlite3_open_v2: code %d", rc)
	}
	t.Cleanup(func() { closeDB(l.db) })
	return l
}

// compare prepares sql with SQLite and checks what it reveals about token
// boundaries against getToken. On success: the end of the first statement
// and the parameter names. On failure: the token at sqlite3_error_offset,
// whose text SQLite quotes in "unrecognized token" and "near" messages.
func (l *sqliteLib) compare(t *testing.T, sql string) {
	t.Helper()
	toks := rawTokens(sql)
	buf := append([]byte(sql), 0)
	var st, tail uintptr
	rc := l.prepare(l.db, &buf[0], -1, &st, &tail)
	off := int(tail - uintptr(unsafe.Pointer(&buf[0])))
	runtime.KeepAlive(buf)
	if rc == 0 {
		if st == 0 {
			return
		}
		var names []string
		for i := int32(1); i <= l.pcount(st); i++ {
			names = append(names, l.pname(st, i))
		}
		l.finalize(st)
		end, numbered := len(sql), false
		var goNames []string
		seen := map[string]bool{}
		for _, tk := range toks {
			if tk.kind == tokPunct && tk.text == ";" {
				end = tk.off + 1
				break
			}
			if tk.kind != tokVariable {
				continue
			}
			switch {
			case tk.text == "?":
				goNames = append(goNames, "")
			case tk.text[0] == '?':
				numbered = true
			case !seen[tk.text]:
				seen[tk.text] = true
				goNames = append(goNames, tk.text)
			}
		}
		if off != end {
			t.Errorf("%q: SQLite ends the statement at %d, the lexer at %d", sql, off, end)
		}
		if !numbered && strings.Join(names, "\x00") != strings.Join(goNames, "\x00") {
			t.Errorf("%q: SQLite parameters %q, lexer %q", sql, names, goNames)
		}
		return
	}
	msg, eo := l.errmsg(l.db), int(l.erroff(l.db))
	var want string
	if s, ok := strings.CutPrefix(msg, `unrecognized token: "`); ok {
		want = strings.TrimSuffix(s, `"`)
	} else if i := strings.Index(msg, `near "`); i >= 0 {
		want = strings.TrimSuffix(msg[i+len(`near "`):], `": syntax error`)
	} else {
		return
	}
	if eo < 0 {
		return
	}
	for _, tk := range toks {
		if tk.off == eo {
			if tk.text != want {
				t.Errorf("%q: SQLite token %q at %d (%s), lexer %q", sql, want, eo, msg, tk.text)
			}
			return
		}
	}
	t.Errorf("%q: SQLite token %q at %d (%s), lexer has no token there", sql, want, eo, msg)
}

func TestLexerMatchesSQLite(t *testing.T) {
	if testing.Short() {
		t.Skip("compares the lexer with SQLite on random inputs")
	}
	l := loadSQLite(t)
	for _, sql := range []string{
		"SELECT $a('x) AS v, 1 --')",
		"SELECT $a('x) ; SELECT ';'",
		"SELECT @a(b) + :c::d + #e + $f::g(h) AS v; SELECT 2",
		"SELECT ?12, ?, ?3",
		"SELECT ?, ?",
		"SELECT x'00'', 1 --'",
		"SELECT 1e+5, .5, 0x1F, 1_000, 1.5e-3",
		"\xEF\xBB\xBFSELECT 1; SELECT 2",
		" \vSELECT 1; SELECT 2",
		"\vSELECT 1",
		"SELECT 1 /* x */ ; SELECT 2",
		"SELECT 1 -- ;\n; SELECT 2",
		"SELECT [a;b] FROM (SELECT 1 AS [a;b]); SELECT 2",
		"SELECT `a``;` FROM (SELECT 1 AS `a``;`); SELECT 2",
		"SELECT 1 ->> '$.a'; SELECT 2",
		"SELECT 1 || 2 <> 3 != 4 == 5 <= 6 >= 7 << 8 >> 9;",
		"SELECT $a(x\vy)",
		"SELECT a$b FROM (SELECT 1 AS a$b);x",
		"SELECT 1/*",
		"SELECT 1/",
		"SELECT 1abc",
		"SELECT 1e+a",
		"SELECT x'abc'",
		"SELECT x'0g' 1",
		"SELECT !1",
		"SELECT $(",
		"SELECT $a(b c)",
	} {
		l.compare(t, sql)
	}
	pieces := []string{
		"$", "@", ":", "#", "?", "(", ")", "'", "\"", "`", "[", "]", "x", "X",
		"0", "1", "9", "e", "E", ".", "+", "-", "_", "/", "*", " ", "\t", "\n",
		"\v", "\f", "\r", "\xEF\xBB\xBF", "\xEF", "\xBB", ";", "|", "<", ">",
		"=", "!", "a", "b", "f", "::", "--", "/*", "*/", "0x", "\\", "^", "~",
		",", "%", "&", "\xC3\xA9",
	}
	r := rand.New(rand.NewSource(1))
	var b strings.Builder
	for range 150_000 {
		b.Reset()
		b.WriteString("SELECT ")
		for k := r.Intn(12) + 1; k > 0; k-- {
			b.WriteString(pieces[r.Intn(len(pieces))])
		}
		l.compare(t, b.String())
		if t.Failed() {
			return
		}
	}
}
