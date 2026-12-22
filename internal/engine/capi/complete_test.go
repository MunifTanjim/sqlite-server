package capi

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/ebitengine/purego"
)

const triggerSQL = "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES (1); SELECT 1; END;"

var completeCases = []struct {
	sql  string
	want bool
}{
	{"SELECT 1;", true},
	{"SELECT 1", false},
	{"SELECT ';'", false},
	{"SELECT ';';", true},
	{"SELECT 1 -- ;", false},
	{"SELECT 1; -- c", false},
	{"SELECT 1; -- c\n", true},
	{"SELECT 1; /* c", false},
	{"/* ; */", false},
	{"/* ; */;", true},
	{";", true},
	{"", false},
	{"CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES (1);", false},
	{"CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES (1); SELECT 1;", false},
	{triggerSQL, true},
	{"create trigger tr after insert on t begin select 1; end;", true},
	{"CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;", true},
	{"CREATE TEMPORARY TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1;", false},
	{"EXPLAIN CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;", true},
	{"EXPLAIN CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1;", false},
	{`SELECT "a;b";`, true},
	{"SELECT `a;b`;", true},
	{"SELECT [x;y];", true},
	{"SELECT [x;y", false},
	{"SELECT trigger FROM x;", true},
	{"SELECT end FROM x;", true},
	{"SELECT $end; SELECT 1;", true},
}

func TestComplete(t *testing.T) {
	for _, tc := range completeCases {
		if got := complete(tc.sql); got != tc.want {
			t.Errorf("complete(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

// TestCompleteMatchesSQLite checks the cases against sqlite3_complete of the
// sqlite profile's library.
func TestCompleteMatchesSQLite(t *testing.T) {
	path := os.Getenv("SQLITE_SERVER_ENGINE_LIB")
	if path == "" {
		path = filepath.Join("..", "..", "..", "lib", runtime.GOOS+"_"+runtime.GOARCH, ProfileSQLite.libName())
	}
	if _, err := os.Stat(path); err != nil {
		t.Skipf("sqlite engine library missing: %v", err)
	}
	h, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		t.Fatal(err)
	}
	defer purego.Dlclose(h)
	var sqliteComplete func(sql *byte) int32
	purego.RegisterLibFunc(&sqliteComplete, h, "sqlite3_complete")
	for _, tc := range completeCases {
		buf := cstring(tc.sql)
		got := sqliteComplete(&buf[0]) != 0
		runtime.KeepAlive(buf)
		if got != tc.want {
			t.Errorf("sqlite3_complete(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

func TestStatementEnd(t *testing.T) {
	for _, tc := range []struct {
		sql, want string
	}{
		{"SELECT 1; SELECT 2;", "SELECT 1;"},
		{"SELECT ';'; SELECT 2", "SELECT ';';"},
		{"SELECT 1 -- ;\n; SELECT 2", "SELECT 1 -- ;\n;"},
		{triggerSQL + " INSERT INTO t VALUES (0);", triggerSQL},
		{"SELECT 1", "SELECT 1"},
		{"SELECT 'a;", "SELECT 'a;"},
		{"; SELECT 1;", ";"},
	} {
		if got := tc.sql[:statementEnd(tc.sql)]; got != tc.want {
			t.Errorf("statementEnd(%q) prefix = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

func TestBlankSQL(t *testing.T) {
	for _, tc := range []struct {
		sql         string
		semis, want bool
	}{
		{"", false, true},
		{" \t\r\n\f", false, true},
		{"-- x", false, true},
		{"/* x */ -- y\n", false, true},
		{"/* unterminated", false, true},
		{";", false, false},
		{" ; -- x", true, true},
		{"SELECT 1", true, false},
		{"'x'", true, false},
		{"- x", true, false},
	} {
		if got := blankSQL(tc.sql, tc.semis); got != tc.want {
			t.Errorf("blankSQL(%q, %v) = %v, want %v", tc.sql, tc.semis, got, tc.want)
		}
	}
}
